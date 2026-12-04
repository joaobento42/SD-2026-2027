# tpf-lider — Líder do arquivo distribuído (sprints E2-01 a E2-03)

## Sprint E2-03: réplicas e colocação

Esta cópia estende o Sprint 2 com um hub WebSocket em `ws://localhost:8765`. As réplicas são processos separados e guardam apenas chunks cifrados e o respetivo cabeçalho — nunca a `master.key`, registos em claro ou catálogo.

Protocolo: `OLA → DESAFIO → PROVA → OK`, seguido de `SUB` e `PUB`. No primeiro acesso a réplica fornece chave pública e token; o token é aleatório, de uso único e só é consumido depois da prova Ed25519. Em acessos seguintes assina um nonce novo de 32 bytes. O hub só permite subscrever `tpf-r-<id>`/`tpf-ctl` e publicar em `tpf-lider`.

### Arranque de réplicas

1. Arrancar o líder e, como `admin-arquivo`, executar `/replica-token` para cada réplica.
2. No módulo Maven irmão `tpf-replica`, criar uma configuração *Application* para `tpf.replica.ReplicaService`, com argumentos, por exemplo: `r1 ws://localhost:8765 8388608 TOKEN`.

Cada réplica cria `dados-replica-<id>/`, o seu par Ed25519, os chunks e `eventos-<id>.txt`. `/estado` mostra réplicas e totais; `/replica-token` e `/replica-remover` exigem o papel `admin-arquivo`.

### Configuração, persistência e concorrência

VM options: `tpf.porto`, `tpf.periodoHbMs`, `tpf.suspeitaMs`, `tpf.mortaMs`, `tpf.tokenValidadeMs`, `tpf.r`, `tpf.wMin`, `tpf.ackTimeoutMs`, `tpf.maxRondas`, `tpf.margemBytes`, `tpf.alfa`, `tpf.backoffMinMs` e `tpf.backoffMaxMs`; os valores por omissão são os do enunciado.

`ReplicaRegistry` escolhe por rendezvous hashing ponderado e reserva espaço na mesma secção sincronizada. O catálogo usa escrita temporária seguida de rename atómico. Callbacks Discord, WebSocket e selagem concorrem, mas ACK só é aceite uma vez, vindo da ligação autenticada que recebeu o `STORE`. O líder tenta até `MAX_RONDAS`; `DURAVEL` exige `max(W_MIN, floor(R/2)+1)`, mesmo que o chunk continue subreplicado.

### Como explicar as decisões na defesa

- **Token e Ed25519:** o token autoriza o primeiro registo e expira/é consumido uma vez; Ed25519 prova que o processo controla a chave privada associada ao ID. Se alguém intercetar o token ainda válido, pode tentar registar primeiro uma chave sua — a prova impede usar a chave legítima sem a respetiva chave privada, mas a entrega manual do token deve ser feita por canal seguro.
- **Desafio assinado:** `tpf-registo|ID|nonce` vincula a assinatura ao protocolo e à identidade, e o nonce novo impede repetir uma prova antiga.
- **Reserva atómica:** se dois escritores observarem o mesmo espaço livre antes de reservarem, ambos podem escolher a mesma capacidade e exceder a quota. Seleção e reserva são métodos sincronizados no `ReplicaRegistry`.
- **Quórum de escrita:** exige-se `max(W_MIN, floor(R/2)+1)`. Com R=5, são necessárias pelo menos 3 confirmações (ou mais se `W_MIN` for maior). W=1 aceita uma única cópia, vulnerável à falha dessa réplica; exigir R confirmações reduz esse risco, mas torna a escrita indisponível sempre que uma das réplicas escolhidas não responder.
- **Chunks imutáveis e líder único:** o hash identifica os bytes cifrados e não há atualização concorrente do mesmo chunk; o quórum aqui mede durabilidade, não resolve conflitos de escritores como num sistema de registos mutáveis.
- **Peso α:** α=0 ignora espaço livre na classificação; α=1 favorece proporcionalmente réplicas com mais espaço; α=2 reforça essa preferência. Réplicas sem margem suficiente são excluídas antes da classificação.
- **ACK após persistência:** impede o líder de contar como durável uma cópia ainda só presente na memória ou parcialmente escrita.
- **Identidade autenticada no ACK:** o líder usa o ID da sessão que publicou a mensagem e exige que corresponda ao ID indicado no ACK e a uma operação pendente, evitando falsificação de outra réplica.

As estruturas concorrentes principais são: `ReplicaRegistry` (métodos sincronizados para tokens, estados, seleção e reservas), `ChunkCatalog` (métodos sincronizados e persistência por ficheiro temporário), `pendentes` (mapa e conjuntos concorrentes) e as sessões/subscrições do `PubSubHub` (mapas concorrentes). A selagem e os callbacks do JDA podem iniciar replicações em threads próprias; callbacks WebSocket atualizam o catálogo sob o respetivo lock.

### Verificação feita nesta entrega

Em 2 de dezembro de 2026, `mvn test` foi executado na raiz do projeto com sucesso: 11 testes passaram. Além dos 6 testes de `ChunkCrypto`, há testes para token de uso único, autenticação WebSocket, rejeição de troca de chave, rendezvous ponderado, escrita replicada por três réplicas e armazenamento da réplica autónoma. A escrita integrada selou um chunk, enviou três `STORE`, validou três `ACK` e marcou o catálogo como `DURAVEL`.

Para demonstrar os cenários manuais do enunciado, inicia o líder e três processos `tpf.replica.ReplicaService` com tokens distintos, depois verifica `/estado`, `dados-lider/catalogo.txt`, `dados-replica-<id>/chunks` e `eventos-<id>.txt`. Para a distribuição de α, mede separadamente em muitas amostras e sem reservar espaço, conforme o enunciado.

O token impede auto-registo por uma chave desconhecida; se intercetado dentro da validade, ainda exige a chave privada para concluir a prova. Assinar prefixo+ID+nonce liga a prova à identidade e ao protocolo. Com `alfa=0` o espaço não influencia a escolha; valores maiores favorecem mais espaço livre. ACK só segue persistência para que durabilidade represente uma cópia recuperável.

Bot Discord (JDA) que atua como líder do arquivo. Cada `/registar` e cada mensagem em `#arquivo`
recebe um LSN, é gravado em `registos.log` com `fsync` antes da resposta e entra no chunk aberto.
O chunk é selado por tamanho ou por tempo, serializado com padding, cifrado com AES-256-GCM e
gravado em `selados/`, com o nome igual ao SHA-256 do conteúdo cifrado.

Os comandos `/estado`, `/config`, `/recuperar`, `/replica-token` e `/replica-remover` mantêm a
resposta provisória do sprint E2-01.

## Pré-requisitos
- Java 17 ou superior e Maven (o IntelliJ traz um)
- Aplicação e bot no Discord Developer Portal, com o *Privileged Intent* **Message Content** ativado
- Servidor Discord com o canal `#arquivo` e o papel `admin-arquivo`

## Variáveis de ambiente
- `DISCORD_TOKEN`: token do bot (Developer Portal).
- `GUILD_ID`: ID do servidor de teste onde os *slash commands* são registados.

## Arrancar no IntelliJ
1. Abrir o `pom.xml` na raiz do Sprint 3 como projeto Maven e esperar pelas dependências.
2. *Run → Edit Configurations → + → Application*: classe `tpf.LeaderBot`, variáveis de ambiente
   `DISCORD_TOKEN=...;GUILD_ID=...` e, se quiseres, VM options como `-Dtpf.selagemMs=5000`.
3. *Run*. A consola mostra `Pasta do líder: <caminho>` e cada evento à medida que acontece.

Parâmetros (`-Dtpf.*`): `tpf.chunkMaxBytes` (65536), `tpf.padBytes` (4096), `tpf.selagemMs` (5000).

## Ficheiros da pasta do líder (`dados-lider/`)

| Ficheiro | Conteúdo |
|---|---|
| `master.key` | 32 bytes de `SecureRandom`, gerada no primeiro arranque, só de leitura para o dono (`r--------` em Linux/macOS; ACL só com o dono em Windows). Se existir com outro tamanho, o líder recusa arrancar. |
| `registos.log` | uma linha por registo: `lsn;instante;autor;canal;texto em Base64` (`instante` em ms desde 1970, UTC) |
| `eventos-lider.txt` | `instante;evento;detalhe`: `REGISTO` (`lsn`, `autor`, `canal`) e `SELADO` (`chunkId`, `lsn=de-ate`, `tamanho` com padding, `motivo=tamanho` ou `tempo`) |
| `selados/<chunkId>.bin` | texto cifrado do chunk, seguido da tag GCM (16 bytes) |
| `selados/<chunkId>.hdr` | `keyVersion;salt;nonce` — `keyVersion` em decimal (sempre 1), `salt` (32 bytes) e `nonce` (12 bytes) em Base64 |

## Formato binário do chunk

Inteiros em *big-endian*; cada texto é precedido do seu comprimento em bytes (UTF-8).

```
nRegistos  int (4 bytes)
nRegistos vezes:
  lsn       long (8 bytes)
  instante  long (8 bytes)
  autor     int n (4 bytes) + n bytes UTF-8
  canal     int n (4 bytes) + n bytes UTF-8
  texto     int n (4 bytes) + n bytes UTF-8
padding    bytes 0x00 até o total ser múltiplo de PAD_BYTES
```

A leitura inversa (`Chunk.ler`) lê `nRegistos` registos e ignora o resto, que é padding.

## Selagem
- O chunk é selado quando o tamanho serializado chega a `CHUNK_MAX_BYTES`. O registo que faz o
  chunk exceder o limite fica nesse chunk e sela-o de imediato, por isso um chunk pode passar dos
  65 536 bytes em menos de um registo; com o padding, o tamanho continua múltiplo de `PAD_BYTES`.
- Também é selado `SELAGEM_MS` depois do seu primeiro registo (`ScheduledExecutorService`). Cada
  chunk tem uma "geração": se já foi selado por tamanho quando o temporizador dispara, o
  temporizador não faz nada, para não selar antes do tempo o chunk seguinte.
- Ao selar: `salt` (32 bytes) e `nonce` (12 bytes) aleatórios; `DEK = HKDF-SHA256(MK, salt,
  "tpf-chunk-v1")` (extração e expansão de um bloco); AES-256-GCM com tag de 128 bits e
  `aad = "tpf-v1" + keyVersion (4 bytes) + salt + nonce`; `chunkId` = SHA-256 do cifrado com a tag.
- `open` verifica por esta ordem: hash contra o `chunkId`, versão da chave e autenticação GCM.

## Testes

Na raiz do Sprint 3, executar `mvn test`. O comando compila os dois módulos e executa 11 testes: os 6 de `ChunkCrypto`, dois de `ReplicaRegistry`, um do hub WebSocket, um da escrita replicada líder-réplicas e um da persistência da réplica autónoma.

No IntelliJ também é possível executar diretamente as classes em `tpf-lider/src/test/java/tpf` e `tpf-replica/src/test/java/tpf/replica`.

## Testar no Discord
Apaga a pasta `dados-lider` para partir do zero, arranca o líder e deixa a consola visível.
Os comandos `grep`, `sha256sum` e `ls` correm no Git Bash.

1. **`/registar texto: olá arquivo`** → `Registado com LSN 1.` A linha `1;...;b2zDoSBhcnF1aXZv`
   já está em `dados-lider/registos.log` (critério 1).
2. **Mensagem em `#arquivo`** → o bot responde `Mensagem de ... registada com LSN 2.` Uma mensagem
   noutro canal não é registada, nem as respostas do bot (critério 2).
3. **Parar e voltar a arrancar** o líder e fazer `/registar` → o LSN é o seguinte ao último do log
   (critério 3).
4. **Esperar 5 s** depois de um registo → `eventos-lider.txt` mostra `SELADO ... motivo=tempo` cerca
   de 5 s depois do `REGISTO` (critério 4).
5. **`/rajada n: 500 intervaloms: 0`** (com o papel `admin-arquivo`) → vários
   `SELADO ... motivo=tamanho` e, 5 s depois, um `motivo=tempo` com o resto.
   `ls -l dados-lider/selados/*.bin` → todos os tamanhos menos 16 (a tag) são múltiplos de 4096 (critério 4).
6. **Nomes e texto em claro** (critério 5):
   - `sha256sum dados-lider/selados/*.bin` → cada hash é igual ao nome do ficheiro;
   - `grep -r "olá arquivo" dados-lider/selados/` → não devolve nada.
7. **Abrir os chunks e adulteração** (critérios 6 e 7): `ChunkCryptoTest`.
8. **Eventos** (critério 8): abrir `dados-lider/eventos-lider.txt` e mostrar as linhas `REGISTO` e `SELADO`.
