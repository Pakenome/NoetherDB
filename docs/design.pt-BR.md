# Design do NoetherDB

[English](design.md) · **Português**

Status: **proposta em revisão**. O WAL e o storage (D1 a D9 e a interface de disco de D16) estão implementados, exceto as [partes listadas abaixo](#partes-do-storage-que-ainda-faltam). O servidor responde requisições (D10, D11), com login e permissões por namespace (parte de D13), mas só no próprio computador: veja [o que falta](#partes-do-servidor-que-ainda-faltam).

O NoetherDB é um banco key-value ordenado, com foco em latência p99 baixa sob alta concorrência e segurança desde o início. O [modelo de ameaças](threat-model.pt-BR.md) complementa este documento.

## Escopo da fase 1

| Operação | Comportamento |
| --- | --- |
| `get(key)` | Devolve o valor ou "não encontrado" |
| `put(key, value)` | Insere ou substitui |
| `delete(key)` | Remove; a resposta é a mesma se a chave não existia |
| `range_scan(start, end, limit)` | Intervalo em ordem de bytes; `limit` é obrigatório |

Chaves e valores são bytes sem interpretação. Chave vazia é inválida.

Regras do `range_scan`:

- `start` e `end` são opcionais. Sem `start`, começa na primeira chave; sem `end`, vai até a última.
- Cada limite informa se inclui ou exclui a própria chave. Não há padrão.
- `limit` igual a zero ou acima do teto é erro. Intervalo vazio ou invertido devolve uma lista vazia.

`delete` não informa se a chave existia porque isso revelaria dados a quem só tem permissão de escrita.

Fora do escopo: SQL, replicação, transações com várias operações, criptografia em repouso (fase 2) e integração com KMS.

## Visão geral

```text
cliente ──TCP/TLS──> noether-server ──> noether-storage ──> noether-wal
                     protocolo,         B+ tree, cache,     log, CRC32,
                     autenticação,      checkpoint,         fsync em lote
                     autorização        recuperação
noether-bench ─────> (gera carga)
```

Esse é o objetivo. Hoje não há TLS, e o `noether-bench` usa o storage direto, sem o servidor.

As dependências seguem um só sentido. O storage não conhece rede nem usuários, e o WAL não conhece a árvore. O `deny.toml` lista quais crates podem depender diretamente do log, do storage, do servidor, do cliente, do protocolo e do `tokio`, e o `cargo deny` recusa qualquer outra. Assim, o storage não pode depender diretamente do `tokio`, do servidor, do cliente ou do protocolo. Isso não fecha todos os caminhos para a rede: `std::net` e outras crates continuam possíveis.

## Decisões

### D1. B+ tree em páginas de 4 KiB

- **Decisão:** B+ tree em arquivo, com slotted pages de 4 KiB. Valores grandes vão para páginas de overflow. O tamanho da página é fixo: faz parte do formato dos arquivos e é a unidade das cotas, então não é uma opção.
- **Motivo:** leituras têm custo previsível e scans são ordenados. Uma LSM-tree escreveria mais rápido, mas a compactação em segundo plano disputa disco e costuma aparecer na cauda da latência.
- **Custo:** escrita aleatória e amplificação de escrita maiores que as de uma LSM.

Cada página leva tipo, identificador, LSN da última alteração e CRC32. O identificador detecta página gravada no lugar errado.

Um valor em overflow nunca é alterado no lugar: um novo valor usa páginas novas. Cada página de overflow guarda a identificação da escrita que a criou. A primeira lista as outras. Para não se repetir depois de reiniciar, cada identificação combina um número aleatório de 64 bits, sorteado ao abrir o banco, com um contador. Se a leitura encontrar uma identificação diferente da esperada, ela recomeça, então nunca mistura partes de dois valores.

Páginas de bitmap registram quais páginas estão em uso. Só operações que adicionam ou liberam páginas passam por elas, uma por vez, em um trecho curto e sem I/O.

### D2. Uma árvore por namespace

- **Decisão:** cada namespace tem sua própria árvore. A página raiz de cada árvore não muda de lugar: quando a raiz se divide, o conteúdo desce para páginas novas.
- **Motivo:** um scan não consegue atravessar para outro namespace, nem por erro de cálculo de prefixo. A raiz fixa dispensa um latch extra para o ponteiro da raiz.

O catálogo, que é mais uma árvore, leva de cada nome à raiz dele.

**A criação de um namespace** é um único registro do WAL, com a página raiz, o bitmap e o nome. Assim, uma queda deixa o namespace inteiro ou não deixa nada. O mesmo vale para toda operação que pega ou libera páginas, como divisões, raízes novas e valores grandes: as páginas e o que aponta para elas mudam no mesmo registro.

- **Limite:** versões anteriores a essa regra usavam dois registros, e uma queda entre eles deixava uma página marcada como em uso para sempre. O `verify` conta essas páginas em `leaked`. Elas só desperdiçam espaço, 4 KiB cada. O banco não as recupera, porque saber que nada aponta para uma página exige ler todas as árvores, e fazer isso a cada abertura a deixaria lenta.

**A remoção de um namespace** tem duas partes:

1. O catálogo ganha uma entrada para a árvore removida, com uma chave maior que qualquer nome, e depois perde o nome. A remoção é confirmada quando as duas mudanças estão duráveis. Depois de uma queda entre elas, o banco encontra as duas ao abrir, descarta a entrada, e o namespace continua inteiro.
2. Uma thread libera as páginas, uma folha por vez. Depois de cada passo, o que resta é uma árvore válida, então uma queda não perde páginas. O último passo libera a raiz e remove a entrada, em um único registro do WAL. Ao reabrir, ela continua de onde parou. Se o catálogo estiver danificado, o banco abre, mas não libera nada.

- **Quem estava usando:** a remoção espera as operações em andamento no namespace. As seguintes, por uma referência antiga, recebem `NamespaceRemoved`, mas só quando a remoção está durável (D5). Uma escrita anterior à remoção ainda recebe o próprio resultado.
- **Entradas desconhecidas:** só a chave exata de uma árvore removida é liberada. Qualquer outra chave maior que um nome vem de uma versão mais nova, então ela é mantida, e o `verify` a acusa como erro.
- **Lista de namespaces:** em ordem de bytes, com limite e continuação, como o `range_scan`, e com a mesma consistência (D5). Ela não traz os removidos. O storage devolve todos os nomes, então esconder os internos é papel do servidor.
- **Mesmo nome:** ele pode ser criado de novo na hora, com outra árvore, e começa vazio. Referências antigas não chegam a ele.
- **Motivo:** a remoção não depende do tamanho do namespace, e nenhuma operação vê uma página que já é de outro. Os formatos das páginas, do WAL e do arquivo de controle não mudaram.
- **Custo:** o espaço volta aos poucos, e só dentro do arquivo de dados, que não encolhe.

**Cota de um namespace:** um limite para as páginas de 4 KiB dele, com a raiz, as páginas internas e as dos valores grandes. É o espaço que ele ocupa no disco, e o `verify` compara a contagem com as páginas reais.

- **Onde fica:** em uma entrada do catálogo com o limite e as páginas em uso, ligada à raiz da árvore. Assim, um namespace criado de novo com o mesmo nome não herda a cota. Uma versão sem cotas pode liberar uma raiz e deixar a cota dela para trás, então criar um namespace também apaga qualquer cota da raiz dele, no mesmo registro do WAL. Os formatos das páginas, do WAL e do arquivo de controle não mudaram.
- **Sempre certa:** a contagem muda no mesmo registro do WAL que as páginas, então uma queda mantém as duas ou nenhuma. A página com a contagem fica com o latch até o registro entrar no log, então escritas simultâneas não passam juntas do limite.
- **No limite:** um `put` que precisa de mais páginas do que libera falha com `QuotaExceeded` e não muda nada. O que cabe nas páginas em uso funciona, e o `delete` também. A recusa só é informada quando o que esgotou a cota está durável (D5).
- **Baixar o limite** para menos que o uso não remove nada: o namespace só não pode crescer.
- **Custo:** sem cota, uma escrita só confere que não há uma. Com cota, as operações que pegam ou liberam páginas também mudam uma página do catálogo. Elas já passam uma por vez pelo alocador, mas agora ficam nele um pouco mais.
- **Comandos:** `set-quota` define ou retira o limite de um namespace, com o servidor parado, e `list-namespaces` mostra o limite e as páginas em uso. Sem limite, ninguém conta as páginas, então nenhuma aparece. Os namespaces internos não podem ter um, porque ele poderia impedir a retirada de um acesso. Uma mudança de cota não aparece em `list-changes`.
- **Limites:**
  - O `delete` pode não baixar o uso na hora, porque uma folha só é liberada quando fica vazia. Até lá, o espaço só serve a chaves que vão para a mesma folha.
  - Dar uma cota a um namespace que já tem dados lê quase toda a árvore dele e pode demorar. **As escritas dele esperam enquanto isso**, cada uma com uma thread, então no servidor os outros também poderiam esperar. As leituras dele continuam. Trocar o limite depois não conta nada. No programa isso só acontece com o servidor parado: o primeiro `set-quota` de um namespace grande demora, e o servidor não pode iniciar até ele terminar.
  - Versões de antes das cotas as ignoram e não contam, e o `verify` delas acusa a entrada como dano. De volta a esta versão, o `verify` avisa que a contagem está errada. Tirar a cota e definir de novo conta desde o início.
  - O que esta versão não corrige sozinha: um namespace que a versão antiga criou em uma raiz com cota antiga continua com ela, até a cota ser tirada. Uma cota órfã, cuja raiz não é de um namespace, não limita ninguém. O `verify` a conta à parte e continua, e ela some quando um namespace pega essa raiz. O conteúdo dela não importa, então uma danificada também não impede isso. Se o dano deu a ela páginas próprias, elas não são liberadas, e o `verify` as conta como perdidas. Se essas páginas estão quebradas ou são de outro dado, o `verify` para com erro até um namespace pegar aquela raiz. Um namespace que perdeu o nome por um dano deixa os mesmos sinais que uma versão antiga, então o `Ok` do `verify` não basta: páginas perdidas junto com cotas órfãs podem indicar um namespace perdido.
  - Uma entrada de cota com o tamanho errado é um dano e não é ignorada: as escritas que pegam ou liberam páginas falham, **inclusive o `delete`**, e trocar o limite também. Tirar a cota e definir de novo resolve.

### D3. Latches por página, sempre de cima para baixo

- **Decisão:** latch coupling. A leitura usa latches compartilhados. A escrita desce com latches compartilhados e pega o exclusivo só na folha. Se a folha precisar ser dividida ou removida, a descida recomeça com latches exclusivos, liberando os ancestrais assim que ficam seguros.
- **Motivo:** quase todas as escritas afetam só a folha, então a raiz não vira gargalo. A ordem única de aquisição evita deadlock.
- **Regra:** nenhum latch de página é mantido durante leitura de disco, `fsync` ou `.await`. Se a página não está no cache, a operação solta os latches, carrega a página e recomeça a descida.

Não há lock global da árvore. Restam três pontos compartilhados: a tabela do cache, dividida em partições; a reserva de posição no WAL, que é uma seção crítica curta; e dois locks por namespace, que as operações compartilham: um é pego com exclusividade só pela remoção dele, e o outro, só das escritas, pela mudança da cota. Eles serão medidos.

### D4. Scan sem ponteiros entre folhas

- **Decisão:** ao terminar uma folha, o scan desce de novo a partir do limite superior dela.
- **Motivo:** ponteiros entre irmãs exigiriam latches laterais, o que quebra a ordem de D3 e complica a remoção de páginas.
- **Custo:** uma descida a mais por folha, normalmente toda em cache.

### D5. Consistência

- `get`, `put` e `delete` são atômicos e linearizáveis por chave.
- **Leitura só de dado durável.** Se a folha lida tem uma alteração que ainda espera o `fsync`, a resposta espera junto. As páginas acima da folha também contam, porque a remoção de uma folha só altera elas. Isso vale também para "não encontrado" e para cada folha de um scan.
  - **Motivo:** ninguém age com base em um dado que sumiria em uma queda.
  - **Custo:** o p99 de leitura pode subir em páginas muito escritas. Será medido.
- `range_scan` **não é um snapshot**. Cada folha é lida de forma consistente, mas escritas concorrentes podem aparecer em uma parte do resultado e não em outra. Uma chave que existe durante todo o scan, dentro do intervalo e do `limit`, aparece exatamente uma vez.
  - **Motivo:** snapshot exige MVCC, com versões antigas e coleta de lixo. Fica para uma fase futura.

### D6. WAL somente com redo

- **Decisão:** toda alteração entra no WAL antes de chegar ao arquivo de dados. Cada operação gera um único registro, mesmo quando divide várias páginas. O registro vale inteiro ou não vale.
- **Motivo:** sem transações de várias operações, não há o que desfazer. O registro traz os bytes que mudaram em cada página e o LSN anterior dela. Assim, a recuperação não precisa conhecer a árvore e recusa um registro que não combina com a página.
- **Páginas parciais:** uma queda pode deixar uma página de 4 KiB escrita pela metade. Por isso, a primeira alteração de cada página depois do **início** de um checkpoint (D9) grava a página inteira no WAL. Essa verificação é refeita ao reservar a posição no log, para que um checkpoint iniciado no mesmo instante não seja ignorado.

### D7. Confirmação só depois do fsync, em lote

- **Decisão:** o cliente recebe "ok" somente depois que o registro está durável. As escritas que chegam durante um `fsync` entram juntas no próximo lote. Há um só lote em gravação por vez, sem espera artificial para enchê-lo.
- **Motivo:** divide o custo do `fsync` entre clientes sem somar atraso quando a carga é baixa.
- **Falha de escrita ou de `fsync` no WAL:** o banco para de aceitar operações, leituras incluídas, e exige reinício. Ele para na hora, mesmo que ninguém esperasse por aquela escrita. Uma leitura já em andamento ainda pode responder. Repetir o `fsync` não é seguro, porque o sistema operacional pode já ter descartado os dados.
- **Escrita sem resposta:** se a conexão cair ou o banco parar antes do "ok", o resultado é **desconhecido**. A escrita pode aparecer ou não depois do reinício. O mesmo vale para um cliente que desiste de esperar.
  - **Ela ainda pode ser feita mais tarde,** a não ser que o banco tenha parado, e desfazer uma mudança mais nova da mesma chave, mesmo confirmada, sem nenhum aviso. Basta o servidor estar ocupado, sem nada errado na rede. Não há um limite conhecido para essa demora.
  - **Não há ordem entre conexões.** Fechar uma não cancela o que o servidor já aceitou dela, e uma escrita feita em outra pode passar na frente. Ler a chave antes não resolve, porque a escrita atrasada ainda pode ser feita depois da leitura.
  - Repetir um `put` ou `delete` idêntico só é seguro se a chave não mudar de novo, nem pelo mesmo cliente.

### D8. Recuperação que não esconde corrupção

Formato do log:

- O WAL é dividido em segmentos numerados, que não são reutilizados.
- Cada lote começa em um múltiplo de 4 KiB. O cabeçalho traz uma marca fixa, o identificador aleatório do banco, o segmento, um número de sequência, o tamanho e o CRC32 do cabeçalho e dos registros. O layout exato está em `crates/noether-wal/src/format.rs`.
- **Fixo em todas as versões:** a marca, a versão do formato e o identificador do banco, que são os bytes 0 a 23 de um lote, nunca mudam de lugar. O resto pode mudar. O primeiro byte de cada registro do storage é sempre a versão dele.
- Um registro tem até 1 MiB e um lote, até 4 MiB. Quando o próximo lote está cheio, novas escritas esperam.

Recuperação:

- **Decisão:** a leitura para no primeiro lote inválido. O banco se recusa a iniciar se algo mostrar que não foi uma única escrita interrompida: outro segmento depois dele, mais bytes do que o lote ocuparia ou o cabeçalho de um lote posterior em um dos próximos múltiplos de 4 KiB.
- **Motivo:** um lote só é gravado, e um segmento só é criado, depois que tudo antes dele está durável (D7). Portanto, qualquer coisa depois do trecho inválido prova que ele já tinha sido confirmado. Truncar em silêncio perderia dados.
- **Nome inesperado:** um segmento tem o nome do seu número, sempre do mesmo jeito. Se qualquer outro nome na pasta do log termina em `.wal`, o banco se recusa a iniciar e diz o nome, porque pode ser um segmento renomeado. Isso vem antes de qualquer mudança em `data`, `control` ou nos segmentos. A pasta `wal` e os arquivos `lock` podem ser criados, se faltarem. Antes, ele ignorava esse arquivo e podia abrir sem dados confirmados. O arquivo volta ao lugar quando recebe de novo o nome antigo.
  - **Exceção:** o nome exato de um segmento depois de `._`, como `._0000000000000001.wal`, é ignorado. Em discos como os exFAT, o macOS pode guardar em um arquivo com esse nome o que o disco não tem onde pôr, e um banco sadio seria recusado. Isso é dedução, não testamos em um Mac. O custo é que um segmento de verdade com esse nome não é notado.
  - **Limite:** isso só vê nomes que terminam em `.wal`. Um segmento apagado, ou que ganhou qualquer outro nome, não existe para o banco, e a perda do último pode passar sem aviso, como no limite abaixo.
- **Final incompleto:** fora desses casos, o trecho é tratado como interrupção normal. Ele é descartado de forma durável antes de aceitar escritas. O storage informa quem abriu o banco (`Db::discarded`), e o programa do servidor e os comandos dele mostram um aviso.
- **Limite:** corrupção no último lote confirmado é indistinguível de um final incompleto e perde esse lote, com aviso. O mesmo acontece com os últimos lotes, até 4 MiB no total, se todos os cabeçalhos deles estiverem danificados. Se o fim do log sumir, como um último segmento apagado, a perda só é percebida quando alcança o ponto de redo. Um lote confirmado com o cabeçalho danificado também é perdido, com aviso, se só o comecinho do lote seguinte chegou ao disco: até o número de sequência, que termina no byte 40, esse começo pode não bastar para provar que havia outro lote. O mesmo vale se foi o primeiro setor do lote seguinte que não chegou ao disco, mesmo que todos os outros tenham chegado: o cabeçalho estava nele, e nada no resto mostra que aquilo é um lote.
- **Versões posteriores:** um lote com o identificador deste banco e outra versão do formato nunca é tratado como escrita interrompida, mesmo incompleto ou depois de um lote danificado. O banco se recusa a iniciar, com um erro próprio (`UnsupportedVersion`), e nenhum arquivo muda. Depois de uma queda, o storage também confere a versão de cada registro que vai aplicar, antes de mudar os arquivos dele. Isso lê essa parte do log mais uma vez.
  - **Limite:** se menos que os primeiros 24 bytes do lote chegaram ao disco, nada diz o que ele era, e ele é descartado como final incompleto.
  - **Limite:** o mesmo erro também pode ser dano. Um bit trocado na versão de um lote parece outra versão, e recusar é o lado seguro.
  - **Limite:** o log é aberto antes de o storage ver os registros. Se ele termina em um lote incompleto desta versão, esse final é descartado mesmo quando um registro anterior é recusado em seguida. Ele nunca foi confirmado, e todos os registros confirmados ficam como estavam.
  - **Regra para formatos novos:** uma mudança que versões antigas não possam ignorar também aumenta a versão do arquivo `control`, que é recusado antes de o log ser tocado (D17).
- **Verificação no storage:** depois de um corte, as posições (LSNs) são reutilizadas. Antes de aceitar escritas, o storage verifica que nenhuma página tem LSN além do fim do log. Se tiver, o lote cortado já tinha sido confirmado, e o banco se recusa a iniciar. Isso lê o arquivo de dados inteiro, então só acontece depois de uma queda: um desligamento normal registra onde o log termina. Com o banco aberto, cada página lida do disco passa pela mesma verificação, e uma com posição que o log não tem é informada como dano. Uma página que já está na memória não é verificada de novo.

- **Identificador secreto:** o identificador do banco nunca sai do servidor. Sem ele, um usuário não consegue guardar bytes que a recuperação confundiria com um lote.
- **Depois de um `fsync` com falha:** o último lote pode existir só no cache do sistema. A recuperação o grava de novo antes de aceitar escritas.

O alinhamento permite achar o próximo lote mesmo com o tamanho corrompido. O custo é o espaço de preenchimento em lotes pequenos.

### D9. Checkpoint contínuo e espaço em disco

- **Início:** o checkpoint registra a posição atual do WAL, chamada ponto de redo.
- **Durante:** as páginas que já estavam alteradas nesse ponto são gravadas aos poucos, com ritmo limitado. Uma página só vai para o disco depois que o WAL está durável até o LSN dela.
- **Fim:** após o `fsync` do arquivo de dados, o ponto de redo é gravado de forma durável, em um de dois slots alternados do arquivo de controle. Só então os segmentos anteriores a ele podem ser apagados. A recuperação sempre começa no último checkpoint **concluído**. Esse `fsync` usa um handle próprio do arquivo de dados: o Windows executa uma operação por vez em cada handle, então, em um handle compartilhado, o `fsync` seguraria as leituras de páginas.
- **Motivo:** gravar tudo de uma vez cria picos de latência.

Limites de espaço:

- O WAL tem um tamanho máximo. Um checkpoint começa na metade dele, ou antes, se o espaço livre, sem o que as escritas em andamento vão usar, ficar abaixo da reserva descrita adiante e o WAL tiver segmentos antigos para remover e ocupar pelo menos 1/8 dessa reserva. A partir de três quartos, o checkpoint acelera e as escritas são desaceleradas. No limite, as escritas novas param até o checkpoint terminar.
  - **Exceção:** o segmento em uso não pode ser removido. Ele sozinho pode chegar ao limite, depois de um lote grande, já que um lote vai até 4 MiB, ou quando o banco abre com um limite menor que o anterior. Nesse caso as escritas continuam, para o WAL passar a um segmento novo e o próximo checkpoint remover o grande.
  - **O limite não é exato:** cada escrita o confere uma vez, antes de entrar no WAL, então as que já passaram ainda entram. O excesso cresce com a quantidade de escritas ao mesmo tempo e com o tamanho delas. O maior visto em um teste foi de cerca de 30 MiB, com 512 threads e valores de 60 KB, mas esse não é um máximo provado.
- **Como as escritas são desaceleradas:** a escrita entra no WAL normalmente, mas a confirmação dela é segurada. O atraso começa em zero nos três quartos e cresce com o quadrado da distância a partir dali, até 100 ms no limite.
  - **Motivo:** clientes que esperam confirmações escrevem menos, então o WAL cresce mais devagar enquanto o checkpoint trabalha, em vez de tudo parar de uma vez. Nenhuma thread ou latch fica presa enquanto isso, e o storage não atrasa leituras, nem da mesma chave: elas só esperam a durabilidade (D5).
  - **Quando acaba:** no fim do atraso, ou antes, se um checkpoint deixar o WAL abaixo de três quartos, se o banco falhar ou se ele fechar. Uma escrita que já estava durável é confirmada mesmo que o banco tenha falhado depois. O servidor só fecha o banco depois de responder, então a parada dele pode demorar a mais até o atraso máximo.
  - **Limite:** isso só desacelera clientes que esperam. Um que abre mais conexões ou envia mais requisições de uma vez ainda pode levar o WAL ao limite. No servidor, uma escrita segurada também conta nas requisições em andamento da conexão e na memória (D11). Então, leituras enviadas depois de 32 delas na mesma conexão esperam, e requisições de outros podem receber `BUSY` se a memória acabar.
- O banco mantém uma reserva de espaço livre, nos discos dos dados e do WAL. As leituras nunca dependem dela. Com menos espaço livre que:
  - **a reserva,** o arquivo de dados para de crescer. Um `put` que precisa de página nova devolve `DISK_FULL`, a não ser que um `delete` tenha liberado uma;
  - **metade dela,** todo `put` devolve `DISK_FULL`;
  - **um quarto dela,** o `delete` também, porque ele também escreve no WAL. O último quarto é para as escritas que já estão a caminho.
- Remover um namespace funciona enquanto o `delete` funciona. Se o catálogo precisar de mais uma página para isso, o arquivo de dados pode crescer, até o mesmo quarto. Sem isso, um disco cheio poderia impedir a operação que mais libera espaço.
- A liberação das páginas de um namespace removido segue os mesmos limites das escritas, espera o WAL a cada 32 passos e é desacelerada junto com elas. Assim, um namespace grande não enche o WAL de uma vez.
- Antes de recusar por falta de espaço para o WAL, a escrita espera um checkpoint, se houver segmentos antigos para remover. O segmento em uso não pode ser removido, então ele é limitado a 1/16 da reserva.
  - **A resposta que a recusa nunca é mais velha que a espera:** a escrita pergunta o espaço livre de novo depois do checkpoint. Se um deles terminar, ou o banco começar a fechar, enquanto o sistema responde, ela pergunta mais uma vez.
  - **Limite:** ela espera no máximo dois checkpoints, porque o primeiro pode ter começado cedo demais para ajudar. Se um terceiro devolver espaço durante a última pergunta, a escrita ainda é recusada. Esperar também por ele poderia não ter fim.
- Uma thread pergunta o espaço livre ao sistema, porque isso pode levar milissegundos. Uma escrita só pergunta quando a última resposta está velha demais ou a recusaria.
  - **Limite:** as escritas prestes a ser recusadas perguntam uma de cada vez, cada uma por si, na ordem em que chegaram. Então cada uma espera as perguntas das que estão na frente dela e, no máximo, uma a mais que isso da thread que pergunta em segundo plano. Uma escrita que espera um checkpoint vai para o fim da fila quando pergunta de novo.
  - **As que cabem não esperam as recusadas:** uma escrita sai da fila assim que a resposta de uma pergunta que começou depois da chegada dela mostra espaço suficiente. São no máximo a pergunta em andamento e a seguinte, a não ser que a seguinte falhe ou ainda mostre espaço de menos.
  - **Custo:** com muitas escritas sem espaço ao mesmo tempo, a recusa típica demora mais do que demoraria sem ordem, porque todas esperam a vez, e não só algumas.
- Escritas em andamento contam como espaço já usado, porque o sistema pode ainda não saber delas. Cada uma conta como 128 KiB até o registro entrar no log, e pelo tamanho real daí até ele ficar durável. Então, com muitas ao mesmo tempo, as recusas podem começar um pouco antes.
- **O arquivo cresce antes de as páginas novas serem usadas**, com zeros de verdade. Assim, um checkpoint nunca precisa de mais espaço, e a falta dele durante o crescimento só recusa aquela escrita. A exceção é uma queda que perde o crescimento: o banco só abre quando houver espaço para repeti-lo.
  - **Custo:** cada página nova é gravada duas vezes, e uma escrita a cada 64 páginas novas espera por 256 KiB.
- **Limite:** se outros programas usarem toda a reserva entre duas checagens (a cada 100 ms, ou 500 ms no pior caso), uma escrita no WAL pode falhar. Isso para o banco, inclusive leituras, até ele ser reaberto. Dados confirmados não se perdem. Sistemas de arquivos que copiam ao escrever, como Btrfs e ZFS, ou que comprimem, também podem precisar de espaço para regravar uma página.
- Cada namespace pode ter uma cota de páginas (D2). Mudar uma funciona enquanto o `delete` funciona, a não ser que o catálogo precise de mais uma página.

Uma folha é liberada só quando fica vazia. É mais simples que juntar páginas, mas pode desperdiçar espaço após muitos `delete`.

#### Partes do storage que ainda faltam

Nenhuma da fase 1.

#### Partes do servidor que ainda faltam

- TLS (D12). Por isso, o servidor só escuta em `127.0.0.1` e não tem opção para mudar isso. As senhas passam pela conexão local sem criptografia.
- As permissões não valem com `--no-login`: qualquer programa do computador pode ler e gravar todos os namespaces.
- Administração pela rede e, com ela, os papéis de administração de D13. O administrador do servidor fica registrado, mas o programa só muda usuários e acessos por comandos locais, com o servidor parado.
- Usar pelo programa as mudanças com o servidor ligado (D13). Só a biblioteca as tem.
- Administradores de namespace, e mais de um administrador do servidor.
- Mudar a cota de um namespace (D2) com o servidor ligado, e um registro de quem a mudou.
- Opções no programa para os limites de D11. Hoje eles só existem na biblioteca.
- **Uma conexão pode parar de receber respostas no Windows.** O servidor continua aberto e as outras conexões seguem, mas uma conexão não recebe mais respostas, por muitos segundos ou até o cliente desistir. Nenhuma escrita confirmada se perde. Uma escrita sem resposta fica em dúvida, como no D7: ela pode ter sido feita. Só vimos isso no Windows, com o servidor limitado a um núcleo de um computador com vários, e com muitas requisições ao mesmo tempo. Se você limita o servidor assim, defina a variável de ambiente `TOKIO_WORKER_THREADS=1` antes de iniciá-lo: com ela, o problema não apareceu nos nossos testes. Isso não quer dizer que ele nunca aconteça em outros casos. Não medimos o Linux, um computador com um só núcleo, nem quanto a variável muda a velocidade.

Obrigatório antes de aceitar conexões de fora:

- Da lista acima: TLS.
- Criar um usuário, e criar ou remover um namespace, com o servidor ligado. Dar e retirar acesso, trocar uma senha e remover um usuário já funcionam (D13).
- Registrar qual pessoa fez cada mudança. Hoje toda mudança é do operador local.
- Uma solução para o bloqueio de login entre usuários que dividem um IP (D13).

### D10. Tokio na rede, threads próprias no storage

- **Decisão:** Tokio cuida das conexões. O acesso ao storage roda em um conjunto fixo de threads, com fila limitada. Fila cheia devolve `BUSY`.
- **Sem thread presa no fsync:** depois de colocar o registro no WAL, a thread fica livre. A resposta sai quando o log avisa que o registro está durável. A espera de D5 funciona do mesmo modo.
  - **Quem responde:** a thread do log só repassa a notícia. Outra thread envia essas respostas, para que uma lenta não atrase o próximo lote.
  - **Limite:** uma requisição em espera sai da fila, mas continua contando nas requisições em andamento da conexão e na memória para requisições (D11). Assim, a quantidade em espera é sempre limitada.
  - **Se o `fsync` falha,** todas recebem erro. Na parada, o servidor espera o log antes de fechar o banco.
  - **O que ainda prende uma thread:** uma escrita espera por espaço quando o próximo lote está cheio (D8), quando o log chega ao tamanho máximo ou quando há pouco espaço livre (D9). Ler uma página do disco também prende, assim como limpar o cache quando ele tem páginas alteradas demais. Se isso ocupar todas as threads, as leituras também esperam.
- **Divisão justa:** cada usuário ocupa no máximo uma parte da fila, e cada conexão tem um teto de requisições em andamento.
  - **O que conta:** toda requisição do usuário em andamento, em todas as conexões dele: na fila, em uma thread, esperando o disco ou com a resposta ainda por enviar. Contar só a fila deixaria um usuário ocupar todas as threads e a memória.
  - **No limite,** a requisição recebe `BUSY`, como na fila cheia, e a conexão continua. Os outros não são afetados.
  - **Quando a vaga volta:** logo antes de a resposta ser enviada, então um cliente que espera cada resposta nunca encontra a própria vaga ainda ocupada. Se o cliente sai, a vaga volta quando a requisição termina, então reconectar não dá mais vagas.
  - **Memória:** o servidor só guarda a contagem de usuários com alguma conexão ou requisição em andamento. Só uma senha certa cria uma, então nomes inventados não criam.
  - **Com `--no-login`,** ninguém sabe de quem é cada requisição, então esse limite não vale. Os outros valem, mas um programa pode encher a fila e atrasar os demais.
  - **Limite:** isso não dá a cada usuário a mesma vez. As requisições ainda são atendidas por ordem de chegada, então os outros podem esperar atrás da parte de um usuário ocupado. Vários usuários juntos ainda podem encher a fila, ou as threads do storage se o disco estiver lento.
- **Motivo:** I/O de disco bloqueante dentro do Tokio atrasaria conexões sem relação com ele. Uma fila sem limite trocaria erro visível por latência crescente.

### D11. Protocolo binário com limites explícitos

- **Decisão:** cada frame traz tamanho, versão, operação, identificador da requisição e, nas operações de dados, o namespace.
- O tamanho do frame é validado antes de reservar memória para ele. Os tamanhos de chave e valor são validados dentro do frame, antes de qualquer cópia.
- Namespace inexistente e namespace sem permissão devolvem o mesmo erro.
- **Uma única codificação válida por mensagem.** Bytes a mais, tamanho errado ou valor desconhecido são erros, então dois programas não conseguem ler os mesmos bytes de formas diferentes. O layout exato está em `crates/noether-protocol/src/lib.rs`.
- O tamanho e a versão ficam sempre no mesmo lugar, para que qualquer versão consiga recusar outra.
- **Depois de um erro:** uma requisição acima de um limite recebe um erro, e a conexão continua. Se o frame é grande demais, não faz sentido ou é de outra versão, o servidor responde e fecha, porque os dois lados já não concordam sobre o significado dos bytes.
- Os erros são códigos sem texto, então não vazam dados. Usuário errado e senha errada têm o mesmo código. Dá para criar códigos novos sem mudar a versão: um cliente antigo informa um erro desconhecido para aquela requisição.
- **Cota esgotada:** um `put` que precisa de mais espaço do que resta na cota do namespace (D2) recebe `QUOTA_EXCEEDED` e não tem efeito. A conexão continua, e leituras e `delete` ainda funcionam. Esse código foi acrescentado depois: um cliente anterior o mostra como desconhecido. **Limite:** com a cota quase esgotada, um usuário que só pode escrever consegue descobrir se uma chave existe e o tamanho aproximado do valor: trocar um valor pode caber onde uma chave nova não cabe. A tentativa substitui o valor.
- **Login:** o cliente não envia mais nada até a resposta chegar, e cada conexão faz login uma única vez. Depois disso, ou com `--no-login`, qualquer login é recusado como senha errada, sem ser verificado. Para trocar de usuário, o cliente abre outra conexão. Nomes de usuário e senhas são UTF-8, comparados byte a byte, e os nomes não têm caracteres de controle.
- **Antes do login,** toda requisição que não é login recebe `LOGIN_REQUIRED`, seja qual for o outro erro nela, exceto os erros que fecham a conexão. O prazo de 5 s só conta o tempo de espera pelo cliente. Ele recomeça depois de uma senha errada, mas não depois de outras requisições, então ninguém fica conectado sem tentar fazer login.
- **Várias requisições ao mesmo tempo:** as respostas podem chegar em qualquer ordem, então o cliente não reutiliza o identificador de uma requisição ainda sem resposta. O servidor recusa um repetido e fecha a conexão.
- **Memória:** cada requisição reserva espaço para a maior resposta possível antes de ir para a fila, e devolve o que não usar. Sem espaço, recebe `BUSY`. O frame que cada conexão ainda está recebendo não conta: no máximo 128 KiB para cada uma.
- **Limites por conexão:** com 32 requisições em andamento, o servidor para de ler até responder uma. Conexões acima dos limites são fechadas sem resposta. Todos os endereços do próprio computador contam como um só, então um único programa local pode ocupar as 64 conexões e deixar os outros de fora.
- **Parada:** o servidor para de aceitar e de ler, responde o que já recebeu e fecha o banco.
- Quando uma conexão fecha, por qualquer motivo, as escritas ainda sem resposta têm resultado desconhecido (D7).

A biblioteca cliente, `noether-client`, segue estas regras:

- **Uma conexão para muitas tarefas.** Ela nunca tem mais de 32 requisições sem resposta. As outras esperam a vez, e isso conta no prazo que toda requisição tem.
- **Escritas em dúvida têm um erro próprio,** `UnknownOutcome`: quando o prazo acaba ou a conexão se perde depois que a escrita começou a ser enviada, quando o servidor responde com um erro interno, ou com um código que o cliente não conhece. Qualquer outro erro quer dizer que a escrita não teve efeito. O cliente nunca repete uma requisição nem reconecta sozinho, e o D7 diz quando é seguro o programa repetir uma.
  - O servidor fecha conexões ociosas, então uma escrita enviada nesse momento também fica em dúvida.
  - Um erro que fecha a conexão deixa em dúvida toda escrita sem resposta.
- **Desistir:** uma requisição cujo prazo acaba, ou que o programa abandona, não é enviada se ainda não tinha começado a ser. Se tinha, o frame vai inteiro, e ela ocupa a vaga e o identificador até a resposta chegar. Se o servidor nunca responder, as vagas podem acabar, e o programa precisa conectar de novo.
- **O servidor também não é confiável:** o tamanho de uma resposta é conferido antes de reservar memória, até 4 KiB até o login e 128 KiB depois dele. Uma resposta a uma requisição que não existe, de outro tipo, ou com itens que o scan não pediu fecha a conexão. O mesmo vale para um frame que leva mais de 10 s para chegar depois de começar, ou para ser enviado.
- **Limite:** o cliente só confere se uma resposta faz sentido. Um servidor falso ainda pode dar valores errados, ou confirmar uma escrita que não foi feita.

| Limite | Padrão |
| --- | --- |
| Chave | 512 bytes |
| Valor | 64 KiB |
| Nome de um namespace | 255 bytes |
| Nome de usuário / senha | 64 bytes / 1.024 bytes |
| Frame antes da autenticação | 4 KiB |
| Frame depois da autenticação | 128 KiB |
| `limit` do scan | 1.000 itens |
| Conexões no total / por IP | 1.024 / 64 |
| Requisições em andamento por conexão | 32 |
| Threads do storage | 64 |
| Fila do storage | 1.024 |
| Requisições em andamento por usuário, em todas as conexões | 256 |
| Memória para requisições e respostas | 256 MiB |
| Prazo para TLS e login | 5 s |
| Prazo para receber um frame iniciado | 10 s |
| Prazo para o cliente receber a resposta | 10 s |
| Conexão ociosa | 5 min |
| Prazo para as requisições em andamento na parada | 10 s (3 s no programa para Windows) |
| WAL | 1 GiB |
| Maior atraso de uma escrita perto do limite do WAL | 100 ms |
| Reserva de espaço livre | 256 MiB |
| Cache de páginas | 256 MiB |

Os limites de chaves, valores, nomes, senhas, frames e scans são fixos na fase 1. Os demais são configuráveis, hoje só pela biblioteca, e nenhum pode ser desligado. São pontos de partida, a rever com medições.

A resposta de um scan também respeita o tamanho do frame e pode trazer menos itens que o pedido. Ela diz se pode haver mais, e o cliente continua depois da última chave recebida. O limite de 512 bytes garante vários separadores por página interna.

### D12. Seguro por padrão

- O servidor escuta em `127.0.0.1`. Outra interface vai exigir uma flag explícita **e** TLS configurado. Hoje não há nenhum dos dois, então ele não escuta em outro lugar.
- **TLS em localhost** será opcional, mas recomendado em máquinas compartilhadas: sem ele, o cliente não tem como saber se fala com o servidor verdadeiro. O cliente só envia senha sem TLS se quem o usa pedir isso explicitamente: hoje, chamando `connect_with_password_without_tls`. Ele ainda não tem TLS, então só aceita endereços do próprio computador. **Limite:** se essa porta for encaminhada, como por um túnel SSH, senhas e dados podem sair do computador, e o cliente não tem como perceber.
- Não há usuário ou senha padrão. O comando `create-user` cria a primeira credencial e lê a senha do terminal ou de um arquivo, nunca de argumento de linha de comando.
- Sem credencial criada, o servidor não inicia e explica o que falta. A única exceção é `--no-login`, que precisa ser pedido e mostra um aviso.
- **Pasta de dados:** no Linux e no macOS, é criada com acesso só para o dono, e o servidor não inicia se grupo ou outros tiverem acesso. No Windows, a fase 1 não verifica as permissões: o servidor e os comandos avisam isso ao abrir o banco. Não há pasta padrão: `--dir` é sempre necessário.
- **Arquivo de senha:** no Linux e no macOS, o `create-user` e o `set-password` recusam um em que grupo ou outros tenham qualquer permissão. No Windows não há essa checagem, então quem opera o banco precisa proteger o arquivo.
- TLS vai usar rustls, sem OpenSSL. O provedor criptográfico proposto é `ring`.

### D13. Autenticação e autorização

Senhas e login:

- Senhas usam Argon2id, com sal por usuário. Parâmetros iniciais: 19 MiB, 2 iterações, 1 via. A comparação é a da própria crate, em tempo constante.
- Há no máximo 4 verificações simultâneas, sendo até 2 por IP, e uma fila de 64 logins. Cada conexão tenta um login por vez.
- Depois de 5 falhas do mesmo usuário a partir do mesmo IP, cada nova tentativa espera mais, até 30 s. Não há bloqueio permanente: a espera acaba sozinha, e as falhas de um IP não afetam os outros.
  - As esperas são de 1, 2, 4, 8, 16 e, daí em diante, sempre 30 s. Uma senha certa, ou 15 minutos sem falhas, recomeça a contagem. Nomes que não existem também contam.
  - De várias tentativas que esperaram ao mesmo tempo, uma é verificada e as outras recebem `BUSY`. Assim, abrir mais conexões não dá mais tentativas.
  - **Limite:** alguém no mesmo IP que erre de propósito, sem parar, a senha de outro usuário pode **barrar o login dessa pessoa enquanto o ataque durar**, e não só atrasar. Neste computador, todos os programas têm o mesmo IP. Isso precisa ser repensado antes de o servidor aceitar conexões de fora, onde muitos usuários também podem dividir um IP.
  - Quem desconecta durante a espera, ou fecha só o seu lado de envio, fica sem resposta, devolve a vaga da conexão na hora, e encontra a mesma espera quando volta. Se o cliente já tinha enviado algo depois do login, o servidor só percebe no fim da espera.
  - O servidor lembra até 10.000 pares de usuário e IP, e esquece primeiro os mais antigos.
- Usuário inexistente também passa por uma verificação, para que o tempo de resposta não revele quais nomes existem.
- Os hashes são lidos quando o servidor inicia, e o de um usuário de novo depois de uma mudança dele. O servidor se recusa a iniciar se um estiver danificado ou tiver outros parâmetros, porque levaria um tempo diferente.

Permissões:

| Papel | Pode |
| --- | --- |
| Leitura em um namespace | `get` e `range_scan` |
| Escrita em um namespace | `put` e `delete` |
| Administração de um namespace | Conceder e retirar leitura e escrita naquele namespace |
| Administração do servidor | Criar e remover usuários e namespaces, definir cotas e nomear administradores de namespace |

Os dois papéis de administração ainda não existem, como [listado acima](#partes-do-servidor-que-ainda-faltam). Até lá, o operador local cuida de usuários, namespaces, cotas e acessos.

- O padrão é negar. Nenhum papel de administração inclui ler ou escrever dados.
- Um administrador pode conceder acesso a si mesmo. Impedir isso seria ilusório, porque ele poderia usar outra conta. Por isso, toda mudança de permissão é explícita e registrada: quem fez, para quem, em qual namespace e quando.
- A primeira credencial é de administração do servidor. O último administrador do servidor não pode ser removido.
- A checagem fica em um só ponto, antes de a requisição chegar ao storage. Um namespace negado, interno ou que não existe recebe ali a mesma resposta.
- Só as mudanças de acesso são guardadas, em um namespace interno, numeradas a partir de zero. O acesso de cada usuário é a soma delas. Assim, a mudança e o registro dela são uma única escrita, e uma queda não pode deixar um sem o outro.
- Cada mudança traz o próprio número, e a contagem das mudanças fica em outro namespace interno: zero antes da primeira, e atualizada depois de cada uma.
- As mudanças são lidas quando o servidor inicia, e de novo a cada mudança feita com ele ligado. Ele se recusa a iniciar se uma estiver danificada, faltando, copiada ou trocada de lugar, ou se a contagem faltar ou não bater, porque um acesso retirado poderia ter voltado. Isso inclui a última mudança. Os comandos locais recusam o mesmo.
- Ele também recusa mudanças que nenhum comando faz depois das anteriores, como remover o administrador, criar um usuário que já tem mudanças ou mudar um que foi removido. Nada é apagado antes de todas as mudanças serem aceitas. **Limite:** a criação dos usuários mais antigos não foi registrada, então, nos bancos deles, uma mudança para um nome que nunca existiu só é percebida se precisar de um usuário guardado.
- Uma mudança a mais que a contagem é o que sobra de uma queda entre as duas gravações, também depois da primeira. Ela é aceita, e a contagem é corrigida antes de qualquer outra mudança. Até lá, a perda só dessa mudança não seria percebida.
- **Limites:** o servidor não percebe
  - quem altera os arquivos de propósito, porque também pode alterar a contagem;
  - um registro com outros direitos, outro usuário ou outra ação, se ele ainda fizer sentido depois dos anteriores e o storage aceitar a página dele: cada página tem um CRC32, mas o registro não tem uma verificação própria;
  - a volta do banco inteiro a um estado anterior, porque a contagem volta junto. Isso acontece com uma cópia antiga, ou no caso raro de D8 em que uma queda perde os últimos lotes do log. Depois de restaurar uma cópia, ou depois do aviso de que o log tinha um final incompleto, confira os acessos com `list-users`. Se arquivos inteiros do log sumirem, pode não haver aviso.
- **Versões de antes das permissões as ignoram.** Elas abrem o mesmo banco, e qualquer usuário que faça login pode ler e gravar tudo. Não use uma delas em um banco que depende das permissões.
- **Limite:** o registro nunca é cortado, então cresce a cada mudança, em menos de 450 bytes, sem contar o espaço não usado das páginas. Só as mudanças do operador local acrescentam algo, por comando ou pela biblioteca, e dar ou retirar o que não mudaria nada não acrescenta nada.
- Criar um usuário, trocar uma senha e remover um usuário ficam registrados no mesmo lugar, sem a senha nem o hash, e antes de serem feitos. Assim, uma queda nunca deixa um deles sem registro. **Limite:** se um comando falhar ou for interrompido, o registro de uma criação ou de uma senha nova pode existir sem que a mudança tenha sido feita. Repetir o comando faz a mudança e deixa outro registro. Até lá, o usuário de uma troca de senha interrompida não entra com nenhuma das duas senhas.
- Remover um usuário vale a partir do registro: daí em diante, ele não pode fazer nada e não tem acesso. Se uma queda vier antes de o usuário ser apagado, a próxima abertura termina. Um novo usuário com o mesmo nome começa sem acesso, e criá-lo de novo não traz a senha antiga de volta. As mudanças do usuário removido continuam no registro.
- Remover um namespace é registrado duas vezes: antes de tudo, com o fim de todos os acessos a ele, e quando termina. A partir do primeiro registro, ninguém pode usá-lo, e a próxima abertura termina o que uma queda interrompeu, também sem login. Depois do segundo, um namespace com o mesmo nome é outro: começa vazio e sem acessos. Assim, uma queda nunca deixa o nome livre com acessos antigos, e nenhuma abertura remove o novo por engano.
  - O comando apaga todos os dados, sem volta, então o nome precisa ser repetido em `--confirm`. O espaço é liberado depois, com o banco aberto (D2). Os bytes antigos podem ficar nos arquivos até algo ser gravado por cima, e as cópias do banco também os guardam.
  - **Limite:** um registro adulterado que vire uma remoção faz a próxima abertura do servidor ou o próximo comando, até `list-users`, apagar os dados do namespace, sem volta.
  - **Limite:** o comando precisa gravar o registro antes, então com menos de 128 MiB livres ele é recusado, embora o storage ainda pudesse remover o namespace (D9). Abaixo de 256 MiB, também pode ser recusado se o registro precisar de uma página nova. Para liberar espaço nesse caso, o `delete` funciona até 64 MiB.
  - **Limite:** se a remoção for interrompida depois do primeiro registro, e uma versão de antes das permissões gravar depois nesse namespace, a versão nova ainda termina a remoção, e apaga também o que foi gravado depois.
  - Se um programa remover um namespace direto pelo storage, não há registro. Criá-lo de novo pelo servidor registra antes o fim dos acessos antigos. **Limite:** se o programa também o recriar direto, os acessos antigos continuam, e o servidor não tem como perceber.
- Se a criação do administrador do servidor foi interrompida, e uma versão de antes das permissões criou depois outro usuário, os comandos recusam qualquer outra mudança de usuários e acessos até o `create-user` terminar o administrador.
- Cada usuário guardado tem o hash e o número da mudança que o gerou: a criação ou a última troca de senha. Se esse número não for o da última mudança desse tipo, só esse usuário fica de fora, e os outros entram normalmente. É o que sobra se a página dos usuários voltar a um estado anterior, ou se uma queda ou um erro vier entre o registro da senha nova e a própria senha.
  - O cliente recebe o mesmo erro, depois do mesmo trabalho, de um usuário que não existe. O operador vê o nome em um aviso quando o servidor inicia, e em `list-users`. O `set-password` resolve, também para o administrador do servidor. Se nenhum usuário puder entrar, o servidor não inicia e diz por quê.
  - Usuários guardados por versões anteriores não têm número, e mantêm a senha até a próxima troca. O servidor lembra, junto da contagem, a partir de qual mudança toda senha tem número. Esse marco é gravado uma vez, antes da primeira senha nova desta versão, e nunca mais. Um usuário sem número cuja senha mudou daí em diante também fica de fora. Assim, uma queda no meio da primeira troca também não deixa a senha antiga funcionando.
  - O servidor e os comandos tratam como dano, e recusam como acima, se o marco tiver outro tamanho, for posterior à próxima mudança, ou faltar quando algum usuário tem número.
  - **Limite:** um usuário sem número não tem proteção para as mudanças anteriores ao marco. Se a página dos usuários já tiver voltado a uma senha mais antiga até ali, nada mostra isso.
  - **Limite:** um usuário sem número também não diz de quem é a senha. Se alguém que possa mexer nos arquivos trocar dois deles entre si, cada usuário entra com a senha do outro, e nada mostra isso. Para cada um dos dois, isso dura até esse usuário receber uma senha nova.
  - **Limite:** com menos de 128 MiB livres (D9), o `set-password` é recusado antes de mudar qualquer coisa. Mas, se o espaço acabar entre o registro da mudança e a senha, o usuário fica de fora, até o administrador do servidor. Libere espaço no disco e depois repita o `set-password`.
  - **Limite:** se os usuários e as mudanças voltarem juntos a um estado anterior, nada mostra isso, como dito acima.
  - **Versões anteriores se recusam a iniciar com login** depois que um usuário tem número. Os comandos locais delas não leem as senhas, então ainda abrem o banco, e o `--no-login` também. Uma senha guardada por um desses comandos não tem número, então o usuário fica de fora até o `set-password` ser repetido nesta versão.
- Um servidor com permissões, mas de antes desses registros, se recusa a iniciar com um banco que os tenha. Os de antes das permissões o abrem e ignoram tudo, como dito acima.
- **Mudanças com o servidor ligado:** a biblioteca pode dar e retirar acesso, trocar uma senha e remover um usuário, valendo para as conexões já abertas. Cada mudança é primeiro guardada, com as mesmas regras e o mesmo registro dos comandos locais, e depois o servidor lê aquele usuário de novo. Elas são feitas uma por vez.
  - **Quando vale:** depois que a mudança retorna, nenhuma requisição é aceita com o acesso de antes. Uma requisição é aceita quando a permissão dela é conferida, logo depois de chegar inteira. A conferência e a mudança usam a mesma trava, então não há um momento entre as duas.
  - **Requisições em andamento quando um acesso é retirado:** as já aceitas continuam e são respondidas, mesmo que ainda estejam na fila. Assim, uma escrita aceita antes pode chegar ao disco depois que a mudança retornou. Recusá-las não desfaria as que já estão no storage, e o cliente não saberia distinguir os dois casos. Os limites de D11 dizem quantas podem existir.
    - **Limite:** um `get` ou `range_scan` aceito antes também pode terminar depois que a mudança retornou, e devolver um valor gravado depois dela. Não há prazo para isso se o disco estiver lento. Para cortar também as respostas, troque a senha ou remova o usuário.
  - **Senha nova ou usuário removido:** todas as conexões do usuário são fechadas, sem esperar as respostas. Repetir a mesma senha também as fecha. Uma requisição ainda na fila é descartada quando chega a vez dela, e uma que uma thread já pegou termina sem resposta. Até lá, ela ainda conta na parte da fila daquele usuário (D10), também para conexões novas. Então uma escrita pode ter sido feita ou não, como em qualquer conexão que cai. Um login que estava sendo conferido com a senha antiga é recusado, ou a conexão dele é fechada.
  - **Se uma mudança falhar,** ela pode ter sido guardada ou não. O servidor lê o usuário de novo mesmo assim, e aplica o que está guardado. Se não conseguir ler, fecha as conexões do usuário, que fica de fora até uma mudança dele funcionar ou o servidor iniciar de novo.
  - **Custo:** cada mudança lê o registro inteiro de novo, então demora mais conforme ele cresce. As requisições não esperam essa leitura.
- Uma mudança feita por comando local, ou pela biblioteca com o servidor ligado, tem "local operator" como autor, porque o servidor não sabe quem está usando o computador.
- Usuários de antes das permissões mantêm a senha e começam sem acesso. Se houver só um, ele é o administrador do servidor.
- Credenciais ficam em uma área interna, inacessível pela API de dados: um namespace do mesmo banco cujo nome começa com um byte zero. O servidor responde a requisições para qualquer nome assim como se ele não existisse, com ou sem login.

### D14. Dados sensíveis em memória e nos logs

- Senhas usam tipos com `zeroize`, e as chaves de TLS também vão usar. Isso reduz a exposição, mas não alcança cópias feitas pelo sistema operacional, como swap. O servidor zera as próprias cópias: os frames e buffers por onde passa um login, e a senha que o `create-user` e o `set-password` leem.
  - **Não são zeradas:** a memória de trabalho da crate `argon2`, 19 MiB derivados da senha, e a memória que a `rpassword` usa enquanto a senha é digitada. As duas voltam para o sistema ou para outros usos do programa como estão.
- Os tipos sensíveis não implementam `Debug` com conteúdo. Ainda não há log de requisições: o servidor só mostra avisos e erros. Quando houver, ele vai registrar operação, tamanho, duração e resultado, nunca chaves, valores ou credenciais.

### D15. `unsafe` restrito

- O workspace proíbe `unsafe` no `Cargo.toml`, o que cobre bibliotecas, executáveis e testes. Toda crate em `crates/` herda isso. Um teste falha se uma delas não herdar, ou se o workspace deixar de proibir. Se uma medição um dia justificar, só `noether-storage` poderá usá-lo, e cada bloco precisa de um comentário `SAFETY` com a justificativa e a invariante. O clippy cobra o comentário.

### D16. Partes substituíveis para teste

- **Decisão:** o acesso a disco do WAL e do storage passa por uma interface própria. O parser do protocolo e a validação da configuração são funções sem I/O.
- **Motivo:** só assim é possível simular corte no meio de uma escrita, falha de `fsync`, disco cheio e perda do que ainda não era durável. Incluir isso depois seria caro.
- **Relógio:** com a feature `simulation`, que é só para testes, o storage tira a hora e os bytes aleatórios de uma semente, então as mesmas chamadas sempre fazem o mesmo.
- **Limite:** o relógio do servidor não é substituível. Os testes de prazos dele usam o verdadeiro, ou passam a hora para a função que os calcula.
- **Não é para aplicações:** a interface de disco (`Dir`, `LogFile`, `StdDir` e `Db::open_in`) só é visível porque os testes de vários pacotes precisam dela. Ela fica fora da documentação e pode mudar em qualquer versão. Os erros do WAL também não são visíveis: eles viram erros do storage.

### D17. Formato em disco congelado

- **Decisão:** o formato em disco está congelado: os nomes e o conteúdo do arquivo de dados, do arquivo `control` e do log, e os registros que o servidor guarda de usuários, acessos e mudanças. Também vale para os arquivos `lock`. O protocolo de rede e as interfaces das bibliotecas não fazem parte disso, nem as escolhas que toda versão lê do mesmo jeito: o tamanho dos segmentos do log, quanto o arquivo de dados cresce por vez, qual página livre é usada primeiro e quando um checkpoint acontece.
- **Motivo:** quem guarda dados precisa conseguir usá-los com uma versão posterior.

Regras para mudá-lo:

1. **Uma versão nova abre os bancos deste formato, ou inclui uma ferramenta que os converte.** Nos dois casos, o conteúdo continua o mesmo, tenham os bancos sido fechados ou precisem ser recuperados pelo log, e uma conversão interrompida não perde dados. Uma versão que precisa da conversão se recusa a abrir o banco, não muda nenhum arquivo e diz como convertê-lo. Hoje nenhuma versão precisa disso, então essa ferramenta ainda não existe.
2. **O que uma versão antiga não pode ignorar ganha um número de versão novo.** Ela só pode ignorar algo se continua lendo e gravando todo o resto corretamente, e se a versão nova sabe lidar com o que ela deixa para trás.
   - **No storage,** a versão do arquivo `control` aumenta. A versão antiga então se recusa a abrir o banco, com `UnsupportedVersion`, e não muda nenhum arquivo. Páginas e entradas do catálogo não têm versão própria, então esse é o único jeito de protegê-las. Se o log mudar, a versão do lote ou a do registro, a que mudou, também aumenta (D8).
   - **Em um banco que já existe,** as duas cópias no arquivo `control` recebem a versão nova antes de qualquer outra coisa ser gravada no formato novo. A ordem é: gravar de novo a cópia atual com os mesmos bytes, gravar a versão nova na outra cópia, e depois por cima da atual, com um `fsync` depois de cada escrita. A cópia atual pode ser a única boa, então uma queda nunca pode encontrar as duas danificadas. Esta é uma regra para o futuro: nenhum código faz isso hoje, e nenhum teste cobriu uma queda no meio. Em um banco novo, o arquivo `control` continua sendo o último a ser gravado.
   - **No servidor,** a versão do registro aumenta.
   - **Aumentar um limite também é mudar o formato,** mesmo que nenhum byte mude de lugar: o tamanho de um lote (4 MiB), de um registro do log (1 MiB), do nome de um namespace (255 bytes), de uma chave (512 bytes), de um valor (64 KiB) ou do nome de um usuário (64 bytes). Uma versão antiga pode confundir o que for maior com dano.
3. **O que torna a recusa possível nunca muda de lugar:** o nome `control`, direto na pasta do banco, e as duas cópias dele, nos bytes 0 e 4096; em cada cópia, a marca e a versão (bytes 0 a 7) e o CRC32 dos bytes 0 a 43 (bytes 44 a 47); o nome `wal`, da pasta do log; no log, o que D8 lista; em cada registro de usuário ou de mudança, a versão no primeiro byte.
4. **As travas continuam iguais:** os arquivos chamados `lock`, na pasta do banco e em `wal`, e o tipo de trava usado neles. Só eles impedem uma versão antiga e uma nova de usar o banco ao mesmo tempo, porque o arquivo `control` só é lido na abertura.
5. **Todo formato novo ganha bancos de exemplo,** em `crates/noether-server/tests/format/`. Os que já estão lá nunca são gravados de novo.

Os testes abrem uma cópia de cada exemplo e comparam o conteúdo. Um leitor separado, que não divide código com o banco, também confere que bancos novos continuam sendo gravados neste formato. Outros testes aumentam cada versão e conferem a recusa. Que ninguém troque um exemplo antigo, nem esqueça de aumentar uma versão, depende da revisão de cada mudança.

Limites:

- **Sem volta:** depois que uma versão com formato mais novo, ou uma conversão, muda o arquivo `control`, a antiga não abre mais o banco. Para voltar, é preciso uma cópia de antes.
- **Registros do servidor:** o storage abre antes de o servidor lê-los, então os arquivos dele podem mudar, como em qualquer abertura, antes da recusa. Os usuários, os acessos e as mudanças ficam iguais. Só quem lê um registro o recusa: o `--no-login` ignora usuários e acessos, os comandos locais não recusam um usuário por causa da versão da senha guardada, e um programa que usa o storage direto não lê nenhum dos dois. Se só essa versão for mais nova, o `set-password` substitui a senha por uma no próprio formato.
- **Versões antigas de desenvolvimento:** as de antes da checagem de versões posteriores recusam um arquivo `control` mais novo, mas podem confundir um lote mais novo no meio do log com uma escrita interrompida, e cortá-lo. Por isso, a regra 2 não depende só da versão do log. Versões de antes das permissões ou das cotas as ignoram (D2, D13).
- **Bancos antigos:** os de antes das marcas atuais dos arquivos, `NTRCTL` e `NTRWAL`, não abrem. Os que têm essas marcas, mas são de antes dos exemplos, usam os mesmos números de versão, mas nenhum exemplo os cobre.
- **Exemplos:** eles são pequenos e não têm todos os casos. Por exemplo, nenhum tem um arquivo de dados grande o bastante para uma segunda página de bitmap.
- **Dano:** um formato congelado não protege os dados de um erro no programa nem de um disco com defeito. Guarde cópias.

## Testes e medição

- `proptest` compara sequências de operações com um `BTreeMap`.
- Testes de queda interrompem a escrita em pontos variados e verificam a recuperação.
- Testes de autorização confirmam a negação para cada operação.
- Testes com entradas maliciosas e `cargo-fuzz` cobrem o parser do protocolo.
- `noether-bench` gera carga em taxa constante e conta a latência a partir do horário **planejado** de envio. Assim, uma pausa do servidor aparece no resultado em vez de reduzir a carga. Reporta p50, p99 e p99.9. Hoje ele mede o storage direto, no mesmo processo. Medir pela rede está planejado.

Nenhum número de desempenho será publicado sem medição reproduzível.

## Questões em aberto

1. **Meta de p99.** Falta definir operação, taxa, dataset e hardware de referência. A primeira medição serve de base.
2. **Permissões da pasta no Windows.** Como verificar as ACLs sem `unsafe` no servidor.
