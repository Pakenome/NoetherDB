# Modelo de ameaças do NoetherDB

[English](threat-model.md) · **Português**

Status: **proposta em revisão**. As defesas abaixo são requisitos da fase 1. Só as do WAL, do storage, do protocolo, dos limites de conexão, do login e das permissões de leitura e escrita estão implementadas, exceto as partes que ainda faltam no [storage](design.pt-BR.md#partes-do-storage-que-ainda-faltam) e no [servidor](design.pt-BR.md#partes-do-servidor-que-ainda-faltam). Com `--no-login`, não há permissões: qualquer programa do computador pode ler e gravar todos os dados. As decisões citadas (D1 a D16) estão no [design](design.pt-BR.md).

## O que protegemos

1. **Confidencialidade** das chaves, dos valores e das credenciais.
2. **Integridade** dos dados: só quem tem permissão altera, e corrupção acidental é detectada.
3. **Durabilidade** das escritas confirmadas.
4. **Disponibilidade** diante de clientes defeituosos ou abusivos, dentro dos limites descritos aqui.

Nomes de chaves são tratados como dado sensível, tanto quanto os valores.

## Fronteiras de confiança

- **Rede e servidor:** todo byte recebido é hostil, inclusive depois da autenticação.
- **Usuário autenticado e namespaces:** autenticar não dá acesso a nada por si só.
- **Servidor e disco:** o conteúdo do disco pode estar corrompido por acidente, mas não é tratado como adulterado por um atacante.
- **Operador e administrador do servidor:** são confiáveis. A separação entre administrar e ler dados evita acidentes e deixa registro, mas não impede um administrador mal-intencionado (D13).

## De quem protegemos

| Ator | Capacidade |
| --- | --- |
| Observador na rede | Lê e altera o tráfego |
| Cliente anônimo | Abre conexões e envia qualquer sequência de bytes |
| Usuário autenticado | Tenta ultrapassar suas permissões ou esgotar recursos |
| Outro usuário da mesma máquina | Acessa `127.0.0.1` e tenta ler os arquivos |
| Dependência comprometida | Entra no projeto pela cadeia de suprimentos |

## Ameaças e defesas

| Ameaça | Defesa planejada | Risco que permanece |
| --- | --- | --- |
| Interceptação do tráfego | TLS obrigatório fora de localhost (D12) | O cliente precisa validar o certificado |
| Exposição acidental na rede | Só `127.0.0.1` por padrão; flag explícita e TLS para o resto (D12) | Proxy ou túnel criado pelo operador contorna isso |
| Credencial padrão | Não existe; a criação é obrigatória (D12) | Senha fraca escolhida pelo operador |
| Força bruta de senha | Argon2id e espera crescente por usuário e IP (D13); teto de conexões por IP (D11) | Ataque distribuído por muitos IPs |
| Descoberta de nomes de usuário | Mesmo erro e mesmo trabalho para usuário inexistente (D13) | Diferenças pequenas de tempo |
| Acesso a outro namespace | Negar por padrão, checagem única e árvores separadas (D2, D13) | Permissão concedida por engano; uma versão anterior do servidor, ou a volta do banco inteiro a um estado anterior (D13) |
| Frame malicioso | Limites antes de alocar, parser sem `unsafe`, fuzzing (D11, D15) | Falhas ainda não encontradas |
| Esgotamento de memória ou CPU | Filas, conexões e verificações Argon2 limitadas (D10, D11, D13) | Negação de serviço volumétrica |
| Logins falsos para barrar os legítimos | Teto de verificações por IP e fila própria de login (D13) | Em localhost todos têm o mesmo IP, então um usuário local pode atrasar logins. Errando de propósito com o nome de outra pessoa, pode barrar o login dela enquanto o ataque durar. A repensar antes de aceitar conexões de fora |
| Um usuário ocupa toda a fila | Parte máxima da fila por usuário (D10) | Várias contas combinadas |
| Disco cheio | Cota por namespace, teto do WAL e reserva de espaço (D2, D9) | Namespace sem cota; outros programas que esgotam a reserva, o que para o banco |
| Servidor falso em localhost | TLS local opcional; o cliente não envia senha sem TLS por padrão (D12) | Quem aceita usar sem TLS continua exposto, e hoje não há outro jeito: um programa que ocupa a porta com o servidor parado recebe as senhas, e uma porta encaminhada, como em um túnel SSH, pode levá-las para fora do computador |
| Resposta maliciosa a um cliente | Limites antes de alocar, e toda resposta comparada com a requisição dela (D11) | Valores falsos, e confirmações de escritas que não foram feitas |
| Outro usuário lê a pasta de dados | Acesso só do dono, verificado ao iniciar (D12) | No Windows não há verificação na fase 1 |
| Administrador abusa do cargo | Mudanças de permissão registradas (D13) | O registro não resiste a quem controla a máquina. Hoje toda mudança é do operador local, então ele não diz qual pessoa fez |
| Descoberta de chaves ou namespaces por quem não pode ler | `delete` não informa se a chave existia; mesmo erro para namespace inexistente ou negado (D11) | Diferenças de tempo |
| Conexões lentas ou ociosas | Prazos de login, leitura, escrita e ociosidade (D11) | IPs compartilhados podem atingir o limite juntos |
| Scan abusivo | `limit` obrigatório, com teto (D11) | Muitos scans válidos ainda consomem I/O |
| Vazamento por logs | Tipos sensíveis sem `Debug` que os mostre; só metadados (D14) | Tamanhos e horários revelam padrões de uso |
| Segredo residual na memória | `zeroize` (D14) | Swap, dumps e cópias do sistema operacional |
| Corrupção acidental em disco | CRC32 em páginas e WAL; recusa em iniciar (D1, D8) | Casos não detectados pelo CRC32; corrupção no último lote do WAL perde esse lote, ou os últimos se todos os cabeçalhos deles estiverem danificados, com aviso; o fim do WAL apagado pode não ser percebido (D8) |
| Dependência vulnerável | `Cargo.lock`, `cargo audit`, `cargo deny` | Falha ainda não divulgada |

CRC32 detecta **acidentes**, não ataques. Quem consegue escrever no arquivo também consegue recalcular o checksum.

## Fora do escopo da fase 1

- **Atacante com acesso aos arquivos ou ao disco.** Os dados ficam sem criptografia até a fase 2. Até lá, use criptografia de disco do sistema e restrinja as permissões da pasta de dados.
- **Administrador da máquina malicioso** ou sistema operacional comprometido.
- **Captura do tráfego local.** TLS não é exigido em `127.0.0.1`. Quem consegue capturar o tráfego de loopback já tem privilégios elevados. Se passar pelo servidor não exige privilégio, e por isso está na tabela acima.
- **Negação de serviço volumétrica**, que deve ser tratada na rede.
- **Canais laterais de hardware**, como ataques de cache.
- **Auditoria à prova de adulteração** e proteção contra restauração de uma cópia antiga dos arquivos.

## Regras verificáveis

Cada regra precisa de um teste que falhe se ela deixar de valer. As regras 2 e 3 são de partes que ainda não existem: hoje só o operador do computador dá e retira acesso, e não há flag para escutar fora de localhost.

1. Usuário sem permissão recebe erro em todas as operações, e nenhum dado é lido ou alterado.
2. Conceder, retirar ou criar qualquer acesso exige o papel de administração correspondente e gera um registro.
3. O servidor não inicia fora de localhost sem a flag explícita e sem TLS.
4. O servidor não inicia sem credencial criada, exceto com `--no-login`, nem, no Linux e no macOS, com a pasta de dados aberta a outros usuários.
5. Frame acima do limite é recusado antes da alocação; chave ou valor acima do limite, antes da cópia.
6. Chave vazia e scan sem `limit` são recusados.
7. Disco cheio ou fila cheia devolvem erro, sem perder dado confirmado.
8. Chaves, valores e credenciais não aparecem nos logs, nem em mensagens de erro.

## Revisão

Este documento deve ser revisto sempre que mudar uma fronteira de confiança, o protocolo, a autenticação ou o formato em disco.
