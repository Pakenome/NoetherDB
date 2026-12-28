# Copiar e restaurar um banco

[English](backup.md) · **Português**

Ainda não há um comando de backup. A cópia é feita com as ferramentas do sistema, **com o servidor parado**, e conferida com o comando `verify`. O NoetherDB está em desenvolvimento, então não o use em produção.

## Fazer uma cópia

1. **Pare o servidor** com Ctrl+C e espere o programa terminar. Não o ligue de novo antes de a cópia acabar: nada impede isso.
2. **Copie a pasta inteira** para uma que ainda não exista, em outro disco se possível. O banco são os arquivos `control` e `data` e tudo que está em `wal`. Um sem os outros não serve. Os arquivos chamados `lock` não são necessários, mas não atrapalham.

   No Linux e no macOS, o `-a` também mantém as permissões. Sem elas, a cópia não abre, porque a pasta e a `wal` precisam ser só suas (`chmod 700`):

   ```sh
   cp -a my-data my-copy
   ```

   No Windows, no PowerShell. Lá ninguém confere quem pode ler a pasta, então escolha um lugar que só você possa ler:

   ```powershell
   Copy-Item -Recurse my-data my-copy
   ```

3. **Confira a cópia**, como explicado abaixo.

**Depois de uma queda,** uma cópia também serve, se tiver tudo e for feita antes de qualquer programa abrir o banco de novo. Isso inclui os comandos, como `list-users`. A cópia se recupera ao ser aberta.

**Nunca copie com o servidor ligado.** O sistema pode permitir sem nenhum aviso, mas os arquivos ficam de momentos diferentes. Em um teste, 12 cópias foram feitas durante escritas: 10 não abriram, e 2 abriram. Essas duas são o pior caso, porque parecem funcionar.

## Conferir uma cópia

```sh
cargo run --release -p noether-server -- verify --dir my-copy
```

Ele lê todas as páginas em uso e mostra os namespaces, quantas chaves cada um tem, e quantos usuários e mudanças existem. Nunca mostra chaves nem valores, e nunca cria um banco.

- **Ele muda os arquivos.** Abrir um banco recupera o log, se preciso, e fechá-lo grava o resultado. O conteúdo continua o mesmo, exceto por um fim de log incompleto, que é cortado.
- **Código de saída:** 0 se nenhum dano foi encontrado, 2 se o fim do log estava incompleto e foi cortado, e 1 para qualquer outra coisa, como dano, uma pasta sem banco, um banco em uso ou de uma versão mais nova.
- **Um fim incompleto** é normal depois de uma queda: é uma escrita que nunca foi confirmada. Também pode ser dano na última confirmada. Na cópia de um banco que foi fechado, nunca é normal: faça outra cópia. Ele é cortado na primeira vez, então o próximo `verify` não o mostra.

**Nenhum dano encontrado não quer dizer que a cópia está certa.** Ele não confere:

- se todos os arquivos estão lá e são da mesma cópia. Um `data` mais antigo com os outros arquivos de uma cópia mais nova pode ser aceito, e uma cópia feita depois de uma queda, sem o último arquivo de `wal`, também. Nesses casos faltam escritas, até confirmadas. Então copie sempre a pasta inteira de uma vez, com o servidor parado;
- se a cópia é recente, ou do banco certo: veja os namespaces e quantas chaves eles têm.

## Restaurar

1. **Pare o servidor.** Dê outro nome à pasta atual e guarde-a até tudo funcionar.
2. **Copie o backup para uma pasta nova.** Nunca copie por cima de uma antiga: os arquivos que sobram nela podem se misturar com os da cópia. Mantenha o próprio backup como está.
3. **Confira** com `verify`, e veja os usuários com `list-users`.
4. **Ligue o servidor** na pasta nova.

**Senhas e acessos antigos também voltam.** Uma senha que foi trocada volta a funcionar, assim como os usuários removidos e os acessos retirados depois da cópia. Mude-os de novo antes de ligar o servidor.

## Cuidados

- **Uma cópia é tão secreta quanto o original.** Ela tem todos os dados, sem criptografia, os hashes das senhas e um identificador do banco que não pode vazar ([D8](design.pt-BR.md#d8-recuperação-que-não-esconde-corrupção)).
- **Nunca use a cópia e o original ao mesmo tempo.** Nada impede dois servidores em portas diferentes. Cada um recebe escritas diferentes, e não há como juntá-las depois.
- **Nunca misture arquivos de duas cópias,** nem de uma cópia e do original. Todos têm o mesmo identificador, então isso pode passar despercebido, e dados se perdem.
- **Restaure uma cópia de vez em quando,** em outra pasta, para saber que consegue.
