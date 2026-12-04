# Sprint E2-03 — líder e réplicas

Este projeto tem dois módulos Maven:

| Módulo | Responsabilidade | Classe de arranque |
|---|---|---|
| `tpf-lider` | Bot Discord, cifragem, catálogo, hub WebSocket e colocação | `tpf.LeaderBot` |
| `tpf-replica` | Processo autónomo que autentica, recebe e persiste chunks cifrados | `tpf.replica.ReplicaService` |

## Compilar e testar

Na pasta deste ficheiro:

```powershell
mvn test
```

Maven 3.9.9 foi instalado no perfil do utilizador. Em terminais novos, `mvn --version` confirma a instalação.

Os testes cobrem cifragem, tokens de uso único, autenticação WebSocket, tentativa de trocar a chave de uma réplica registada, rendezvous hashing ponderado, escrita replicada com três ACKs e a persistência feita pela réplica.

## Demonstração no IntelliJ

1. Abre este `pom.xml` como projeto Maven.
2. Cria uma configuração para `tpf.LeaderBot` no módulo `tpf-lider`, com `DISCORD_TOKEN` e `GUILD_ID`.
3. Arranca o líder. No Discord, com o papel `admin-arquivo`, usa `/replica-token` três vezes.
4. Cria três configurações para `tpf.replica.ReplicaService` no módulo `tpf-replica`, com argumentos como `r1 ws://localhost:8765 8388608 TOKEN_1`.
5. Após as três réplicas mostrarem `LIGADO`, usa `/rajada n:50 intervaloms:0` e abre `/estado`.

Também podes iniciar pelo terminal. O líder precisa das variáveis `DISCORD_TOKEN` e `GUILD_ID`; cada processo de réplica recebe o token criado para o seu ID:

```powershell
mvn -pl tpf-lider exec:java
mvn -pl tpf-replica exec:java '-Dexec.args=r1 ws://localhost:8765 8388608 TOKEN_1'
```

Cada réplica guarda a sua chave, ficheiros `.bin` e `.hdr`, e `eventos-<id>.txt` dentro de `dados-replica-<id>`. Depois do primeiro registo é criado o marcador `registered`; as religações seguintes usam `OLA;<id>` sem voltar a usar o token.

Consulta o [README do líder](tpf-lider/README.md) para o protocolo, parâmetros, persistência e guião de defesa.
O [guião de defesa](GUIAO-DEFESA.md) contém a sequência de demonstração e respostas curtas para as perguntas mais prováveis.
