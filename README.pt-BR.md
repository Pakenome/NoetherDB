<p align="center">
  <img src="assets/logo.svg" alt="Logo do ShannonDB" width="200">
</p>

<h1 align="center">ShannonDB</h1>

<p align="center">Banco key-value ordenado em Rust, focado em latência p99 baixa e segurança desde o início.</p>

<p align="center"><a href="README.md">English</a> · <b>Português</b></p>

> **Status: em desenvolvimento, não usar em produção.**
> O write-ahead log e o storage estão implementados e testados. O servidor ainda não existe, então nada consegue se conectar ao banco.

## Documentos

- [Design](docs/design.pt-BR.md): decisões de arquitetura e seus motivos
- [Modelo de ameaças](docs/threat-model.pt-BR.md): o que protegemos e o que fica fora do escopo
- [Segurança](SECURITY.pt-BR.md): como reportar uma vulnerabilidade
- [Como contribuir](CONTRIBUTING.pt-BR.md)

## Crates

| Crate | Papel | Estado |
| --- | --- | --- |
| `shannon-storage` | B+ tree paginada em arquivo, com cache de páginas | Implementado, com [partes faltando](docs/design.pt-BR.md#partes-do-storage-que-ainda-faltam) |
| `shannon-wal` | Write-ahead log com CRC32 e fsync em lote | Implementado |
| `shannon-server` | Protocolo TCP binário e TLS via rustls | Planejado |
| `shannon-bench` | Gerador de carga em taxa constante | Planejado |

## Licença

Licenciado sob [MIT](LICENSE-MIT) ou [Apache-2.0](LICENSE-APACHE), à sua escolha.
