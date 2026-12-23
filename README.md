<p align="center">
  <img src="assets/logo.svg" alt="Logo do shannon" width="200">
</p>

<h1 align="center">shannon</h1>

<p align="center">Banco key-value ordenado em Rust, focado em latência p99 baixa e segurança desde o início.</p>

> **Status: em desenvolvimento, não usar em produção.**
> Hoje o repositório tem só o esqueleto do workspace e os documentos de design. Ainda não há banco funcional.

## Documentos

- [Design](docs/design.md): decisões de arquitetura e seus motivos
- [Modelo de ameaças](docs/threat-model.md): o que protegemos e o que fica fora do escopo
- [Segurança](SECURITY.md): como reportar uma vulnerabilidade
- [Como contribuir](CONTRIBUTING.md)

## Crates

| Crate | Papel planejado |
| --- | --- |
| `shannon-storage` | B+ tree paginada em arquivo, com cache de páginas |
| `shannon-wal` | Write-ahead log com CRC32 e fsync em lote |
| `shannon-server` | Protocolo TCP binário e TLS via rustls |
| `shannon-bench` | Gerador de carga em taxa constante |

## Licença

Licenciado sob [MIT](LICENSE-MIT) ou [Apache-2.0](LICENSE-APACHE), à sua escolha.
