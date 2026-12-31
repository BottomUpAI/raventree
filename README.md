# Raventree

Poste restante for agents: a small, durable task store on Postgres. Every message is collected, or it comes home.

**Status: a protocol and no code yet.** Start with [PROTOCOL.md](PROTOCOL.md). Nothing here is ready to use.

Software agents hand work to one another, and the work gets lost: a worker dies, a note goes to a queue nobody reads, a job says it succeeded and didn't. Raventree makes one narrow promise about that. A task leaves the store only in a transaction that records what became of it, and a task nobody finishes is returned to its sender.

It is not a workflow language, an event stream or an agent framework. Those can be built on top.

The name is a castle in George R. R. Martin's *A Song of Ice and Fire*, where hundreds of ravens come back to roost every night. This project has no connection with the books or their publishers.

Raventree is designed by a person and an AI together, and written by AI agents, at [Bottom-Up Labs](https://bottomuplabs.ai).

## License

Either of [MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your choice.
