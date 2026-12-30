<p align="center">
  <img src="assets/logo.svg" alt="Logo do NoetherDB" width="200">
</p>

<h1 align="center">NoetherDB</h1>

<p align="center">Banco key-value ordenado em Rust, focado em latência p99 baixa e segurança desde o início.</p>

<p align="center"><a href="https://pakenome.github.io/NoetherDB/pt/"><b>Veja como ele funciona no site</b></a></p>

<p align="center"><a href="https://github.com/Pakenome/NoetherDB/actions/workflows/ci.yml"><img src="https://github.com/Pakenome/NoetherDB/actions/workflows/ci.yml/badge.svg?branch=main" alt="Estado do CI"></a></p>

<p align="center"><a href="README.md">English</a> · <b>Português</b></p>

> **Status: em desenvolvimento, não usar em produção.**
> O storage funciona como biblioteca Rust, e há um primeiro servidor com login, que só aceita conexões do próprio computador. Cada usuário tem permissões por namespace. Ainda não há TLS. O formato em disco está congelado: uma versão futura pode exigir a conversão dos bancos gravados nele. Essa versão vai incluir a ferramenta, que ainda não existe, e ela tem de manter todo o conteúdo deles ([regras e limites](docs/design.pt-BR.md#d17-formato-em-disco-congelado)).

## O que já funciona

- `get`, `put`, `delete` e buscas por intervalo na ordem das chaves, com namespaces separados.
- Uma escrita só é confirmada depois de estar durável, e as leituras só devolvem dados duráveis.
- Depois de uma queda, o banco se recupera pelo log. Se o log mostra que dados confirmados se perderam, ele se recusa a abrir. Nem toda perda aparece: um dano bem no fim do log pode parecer uma escrita interrompida, e aí o banco abre sem as últimas escritas confirmadas e avisa que o fim foi cortado. O [design](docs/design.pt-BR.md#d8-recuperação-que-não-esconde-corrupção) explica os limites.
- Com pouco espaço livre no disco, as escritas são recusadas e as leituras continuam. O [design](docs/design.pt-BR.md#d9-checkpoint-contínuo-e-espaço-em-disco) explica os limites.
- Nenhum `unsafe` no código do próprio projeto.

Os testes comparam o banco com um modelo simples em quedas simuladas, falhas de disco e uso concorrente. Uma queda de energia real não foi testada, e ainda não há números de desempenho: p99 baixo é o objetivo, não um resultado medido.

## Como experimentar o storage

Ele não está no crates.io. Adicione a partir deste repositório:

```toml
[dependencies]
noether-storage = { git = "https://github.com/Pakenome/NoetherDB" }
```

```rust,no_run
use std::ops::Bound;
use noether_storage::{Db, Options, Result};

fn main() -> Result<()> {
    let db = Db::open("my-data", Options::default())?;
    let users = match db.namespace(b"users")? {
        Some(users) => users,
        None => db.create_namespace(b"users")?,
    };

    // Só retorna depois que os dados estão duráveis.
    users.put(b"ana", b"1")?;
    users.put(b"bia", b"2")?;
    assert_eq!(users.get(b"ana")?, Some(b"1".to_vec()));

    // Até 100 itens e 1 MiB, na ordem das chaves.
    let page = users.range_scan(Bound::Included(b"a"), Bound::Unbounded, 100, 1 << 20)?;
    for (key, value) in &page.items {
        println!("{} bytes, {} bytes", key.len(), value.len());
    }

    db.close()
}
```

Uma chave tem até 512 bytes e um valor, até 64 KiB. Por padrão, o banco mantém 256 MiB livres no disco e usa até 256 MiB de memória para páginas. Para mudar isso, use por exemplo `Options::default().with_reserve(1 << 30)`. O tamanho da página é sempre 4 KiB. Só um programa por vez pode ter um banco aberto, e os outros recebem `Error::InUse`.

## Servidor

Crie um usuário, com a senha pedida na hora, e um namespace. Permita que o usuário leia e grave ali e inicie o servidor:

```sh
cargo run --release -p noether-server -- create-user --dir my-data --user ana
cargo run --release -p noether-server -- create-namespace --dir my-data --namespace app
cargo run --release -p noether-server -- grant --dir my-data --user ana --namespace app --read --write
cargo run --release -p noether-server -- --dir my-data
```

Ele escuta em `127.0.0.1:18820` até você apertar Ctrl+C. Um usuário não pode fazer nada até você permitir, e isso inclui o primeiro e os criados por versões anteriores. Os outros comandos são `revoke`, `set-password`, `remove-user`, `remove-namespace`, `set-quota`, `list-users`, `list-namespaces`, `list-changes` e `verify`: `--help` explica cada um, e todos exigem o servidor parado. **Versões de antes das permissões as ignoram**, então não abra este banco com uma delas: qualquer usuário poderia usar todos os dados. Para ler a senha de um arquivo, use `--password-file`. No Linux e no macOS, só você pode ter permissão para lê-lo ou alterá-lo (`chmod 600`); no Windows, isso não é verificado. Com `--no-login`, o servidor não precisa de usuário, e qualquer programa do computador pode usar todos os dados. Para programas em Rust, há uma primeira biblioteca cliente, [noether-client](crates/noether-client/src/lib.rs). Para outras linguagens, as mensagens estão em [noether-protocol](crates/noether-protocol/src/lib.rs). O [design](docs/design.pt-BR.md#partes-do-servidor-que-ainda-faltam) lista o que falta.

## Próximos passos

1. Medir a latência do storage.
2. O resto do servidor: TLS e administração pela rede.
3. As [partes do storage que ainda faltam](docs/design.pt-BR.md#partes-do-storage-que-ainda-faltam).

## Documentos

- [Design](docs/design.pt-BR.md): decisões de arquitetura e seus motivos
- [Modelo de ameaças](docs/threat-model.pt-BR.md): o que protegemos e o que fica fora do escopo
- [Copiar e restaurar](docs/backup.pt-BR.md): como copiar um banco com o servidor parado, conferir a cópia e restaurá-la
- [Segurança](SECURITY.pt-BR.md): como reportar uma vulnerabilidade
- [Como contribuir](CONTRIBUTING.pt-BR.md)

## Crates

| Crate | Papel | Estado |
| --- | --- | --- |
| `noether-storage` | B+ tree paginada em arquivo, com cache de páginas | Implementado |
| `noether-wal` | Write-ahead log com CRC32 e fsync em lote | Implementado |
| `noether-server` | Protocolo TCP binário, com login e permissões por namespace | Funciona só no próprio computador, com [partes faltando](docs/design.pt-BR.md#partes-do-servidor-que-ainda-faltam) |
| `noether-protocol` | Mensagens entre cliente e servidor | Pronto |
| `noether-client` | Biblioteca cliente para Rust, com Tokio | Só se conecta ao próprio computador, sem TLS. Se a porta for encaminhada, como por um túnel SSH, senhas e dados podem sair dele |
| `noether-bench` | Gerador de carga em taxa constante | Mede o storage; pela rede, planejado |

## Licença

Licenciado sob a [GNU Affero General Public License, somente a versão 3](LICENSE) (`AGPL-3.0-only`).

Em palavras simples: você pode usar, mudar e vender o NoetherDB. Se distribuir, com ou sem mudanças, tem de oferecer o código dele com esta mesma licença. Se mudar e deixar outras pessoas usarem a sua versão pela rede, tem de oferecer a elas o código dessa versão, também com esta licença. Isso também pode valer para um programa que inclui a biblioteca, então consulte a licença antes de distribuir um ou de oferecê-lo pela rede.

Isto é só um resumo, não conselho jurídico. O que vale é o texto do arquivo [LICENSE](LICENSE).
