# Como contribuir

[English](CONTRIBUTING.md) · **Português**

## Rodar as verificações

Instale o Rust estável com [rustup](https://rustup.rs) e rode:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

O CI roda isso no Linux e no Windows. Ele também roda `cargo audit`, `cargo deny --all-features check` e um fuzzing curto do protocolo.

## Abrir um PR

1. Para mudanças grandes, abra uma issue antes.
2. Crie uma branch a partir da `main`.
3. Inclua testes e atualize os documentos afetados, em inglês e português.
4. Abra o PR explicando o que mudou e por quê. O CI precisa passar antes do merge.

Issues e PRs são bem-vindos nos dois idiomas.

As crates proíbem `unsafe`, e [D15](docs/design.pt-BR.md#d15-unsafe-restrito) diz o que seria preciso para permitir. Mudanças de arquitetura devem atualizar [docs/design.md](docs/design.pt-BR.md).

Vulnerabilidades não vão em issue nem em PR: siga o [SECURITY.md](SECURITY.pt-BR.md).

## Licença

Salvo indicação explícita em contrário, toda contribuição enviada para inclusão no projeto será licenciada sob [AGPL-3.0-only](LICENSE), sem termos adicionais.
