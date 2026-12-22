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


## Formato e distribuição dos manifestos

### Serialização do catálogo

O catálogo é serializado em UTF-8, utilizando `;` como separador de campos e LF como separador de linhas.

A primeira linha contém o contador global de gerações:

`GERACAO;<contador>`

Cada linha seguinte representa um chunk:

`chunkId;lsnDe;lsnAte;tamanho;replicasCsv;estado;geracoesCsv`

| Campo | Descrição |
|---|---|
| chunkId | SHA-256 do conteúdo cifrado, representado por 64 caracteres hexadecimais. |
| lsnDe | Primeiro LSN do chunk. |
| lsnAte | Último LSN do chunk. |
| tamanho | Tamanho do conteúdo cifrado em bytes. |
| replicasCsv | Identificadores das réplicas, separados por vírgulas. |
| estado | SELADO ou DURAVEL. |
| geracoesCsv | Gerações das associações, separadas por vírgulas. |

Os chunks são ordenados pelo seu identificador. As réplicas são igualmente ordenadas pelo identificador, mantendo as respetivas gerações na mesma ordem.

Quando um chunk não possui réplicas associadas, os campos replicasCsv e geracoesCsv ficam vazios.

O contador global preserva a geração máxima já atribuída, incluindo gerações de associações entretanto removidas.

Na reconstrução através de deManifesto(), são validados os campos, os identificadores, os intervalos LSN, as gerações e os duplicados. O catálogo é substituído atomicamente apenas depois de validar o conteúdo completo. As gerações existentes não são reutilizadas.

### Cifragem e versionamento

Antes da cifragem, é construído um envelope composto por:

- Identificador TPF-MANIFESTO-1 seguido de LF.
- Versão representada por um long de oito bytes em big-endian.
- Catálogo serializado em UTF-8.

O envelope é cifrado através de ChunkCrypto, utilizando HKDF e AES-256-GCM. O SHA-256 do ciphertext identifica o manifesto.

Na recuperação, o hash é verificado antes da decifragem. A versão autenticada no conteúdo cifrado tem de corresponder à versão exterior.

A versão é persistida atomicamente em manifesto-versao.txt antes da publicação, garantindo que não é reutilizada após um reinício.

### Distribuição e concorrência

O líder distribui o manifesto às réplicas VIVAS com sessão autenticada ativa através da mensagem:

`MANIFESTO;versao;chunkId;versaoChave;salt;nonce;dados`

Os campos binários são codificados em Base64.

Um lock exclusivo serializa as publicações, impedindo que duas versões sejam encaminhadas fora de ordem. A cifragem e o encaminhamento decorrem sem manter o monitor global do líder.

A revisão distribuída só é atualizada quando todos os destinatários selecionados foram encaminhados com sucesso.

Se ocorrer uma falha parcial, distribuicaoIncompleta permanece ativa e revisaoDistribuida mantém o valor anterior. A versão atribuída permanece consumida.

Na tentativa seguinte, o líder captura novamente o catálogo atual e atribui uma versão superior.

Uma publicação bem-sucedida confirma o encaminhamento, mas não garante a persistência física do manifesto em todas as réplicas. A versão anunciada nos heartbeats permite acompanhar esse estado.

## Recuperação parcial

### Seleção dos chunks e das réplicas

A recuperação parcial utiliza `ChunkCatalog.chunksEntre(de, ate)` para identificar os chunks que intersectam o intervalo LSN solicitado.

A recuperação consulta exclusivamente as réplicas VIVAS ou SUSPEITAS com sessão autenticada ativa. Não lê os ficheiros locais de `selados/` nem `registos.log`, não cria reservas, não envia STORE e não altera as associações no catálogo.

As réplicas são ordenadas por RTT crescente, dando prioridade às que apresentam menor tempo de resposta.

### Medição do RTT através de PING/PONG

O RTT é medido através de mensagens PING/PONG do protocolo WebSocket, com a mesma periodicidade dos heartbeats, sem alterar o formato textual das mensagens HB.

Cada PING possui um identificador de oito bytes e está associado à sessão autenticada da réplica. A duração é calculada através de `System.nanoTime()`.

A política de validade é a seguinte:

- Existe apenas um PING pendente por sessão.
- A ausência de PONG dentro de ACK_TIMEOUT_MS invalida a medição anterior.
- Uma medição expira após três períodos de heartbeat desde a receção do PONG.
- Respostas atrasadas, duplicadas ou pertencentes a sessões antigas são rejeitadas.
- Uma nova sessão não herda medições anteriores.
- Réplicas sem RTT válido ficam no final da ordenação.
- Em caso de empate, utiliza-se o identificador da réplica.

O atributo lastHeartbeat continua a ser utilizado para a deteção de falhas, não como medida de latência.

Esta política corresponde à interpretação adotada pelo grupo para a métrica de tempo de resposta indicada na ficha E2-04.

### Integridade e concorrência

O líder solicita os chunks através de FETCH e correlaciona cada resposta DATA com o pedido pendente, a identidade autenticada, a sessão, o chunkId e o prazo de expiração.

O SHA-256 do ciphertext é verificado antes da decifragem e autenticação AES-GCM.

Se o hash ou a autenticação falharem, é registado:

`INTEGRIDADE;<chunkId>;<replica>`

O líder tenta então outra fonte, sem remover automaticamente a associação do catálogo.

Um timeout de comunicação não constitui uma falha de integridade.

As operações criptográficas e as esperas de rede decorrem fora dos monitores. Após a validação, a sessão e a geração da associação são novamente verificadas antes da conclusão atómica do pedido.

Os registos recuperados são filtrados pelo intervalo solicitado e ordenados por LSN.

Os intervalos indisponíveis são registados através de:

`ERRO;LSN_EM_FALTA;<de>;<ate>`

Uma interrupção cancela o pedido pertencente à operação, preservando o estado de interrupção.

### Contrato da API

Existem duas formas de realizar uma recuperação parcial:

**recuperar(de, ate)**

API estrita que devolve uma lista ordenada de registos apenas quando todos os LSN solicitados estão disponíveis.

Caso existam lacunas, lança `RecuperacaoIncompletaException`, uma subclasse de `IOException`.

Através do método `resultado()` da exceção, o chamador pode consultar os registos recuperados, os intervalos em falta, as réplicas utilizadas, as falhas de integridade e o indicador `completo()`.

**recuperarDetalhado(de, ate)**

API que devolve um resultado detalhado, mesmo quando a recuperação está incompleta.

Permite ao chamador apresentar os registos disponíveis e identificar explicitamente os LSN que não foi possível recuperar.

Esta distinção impede que uma lista parcial seja interpretada incorretamente como uma recuperação integral bem-sucedida.

Ambas as operações são exclusivamente de leitura e não substituem o catálogo nem o histórico de registos do líder.

### ArquivoCheck: ocupação e reparações

Cada réplica persiste a quota efetiva de arranque em `quota-bytes.txt`, em bytes decimais, usando o helper `AtomicFiles` (que tenta `ATOMIC_MOVE` e usa o fallback definido pelo projeto quando não suportado). Isto permite ao analisador calcular a ocupação sem depender de valores presumidos.

Na secção de ocupação, a métrica operacional reproduz `ReplicaService.used()`: soma apenas ficheiros `.bin` diretos de `chunks/` cujo nome é um chunkId, cujo hash corresponde ao nome e cujo `.hdr` está presente. A medição física soma todos os `.bin` encontrados sob `chunks/`, incluindo cópias corrompidas, desconhecidas e sem cabeçalho. Os bytes `.hdr` e os restantes ficheiros da pasta são apresentados separadamente. A percentagem não é limitada a 100%; o desvio-padrão é populacional e usa apenas percentagens calculáveis. Quotas ou leituras indisponíveis são indicadas como parciais, sem valores substitutos.

Para tornar a análise temporal reproduzível, o líder regista `REPLICA_MORTA;<replica>;<chunkIds>` no instante da transição para `MORTA`, capturando as associações do catálogo naquele momento. Cada ciclo de reparação regista `REPARACAO_INICIO;<pedidoId>;<chunkId>`, um `REPARACAO_STORE;<pedidoId>;<chunkId>;<origem>;<destino>` por destino, um `REPARACAO_ACK;<pedidoId>;<chunkId>;<destino>` por confirmação e `REPARACAO_FIM;<pedidoId>;<chunkId>;<resultado>`. Os eventos `ACK` e `REPARACAO` existentes mantêm o formato anterior. O pedido identifica o ciclo, que pode conter vários STORE/ACK.

Com `falhas.txt` no formato `<replica>;<instante ISO-8601>`, o ArquivoCheck calcula o atraso entre a falha e a deteção `MORTA`, o atraso até ao primeiro ciclo de reparação, a duração até ao último ACK correlacionado e o número de chunks distintos reparados. Snapshots ausentes, ciclos incompletos e relações ambíguas entre falhas concorrentes produzem resultados inconclusivos. O ArquivoCheck apenas lê as pastas analisadas.

Na secção Zero-knowledge, o analisador obtém sequências consecutivas de nove code points dos campos autor, canal e texto dos registos de referência, descodificando o texto Base64. Procura os bytes UTF-8 exatos em todos os ficheiros regulares das réplicas, incluindo binários, sem os converter em texto nem os alterar. O estado do pesquisador é mantido entre blocos de leitura, pelo que correspondências nas fronteiras também são detetadas. O relatório mostra ficheiro, offset em bytes e LSN, mas não reproduz o conteúdo encontrado. É uma verificação empírica de texto em claro, não uma prova criptográfica.

Na secção Integridade, `INTEGRIDADE;<chunkId>;<replica>` e `POSSE_FALHOU;<pedido>;<replica>;<chunkId>;<geracao>;<resultado>` são contados por réplica. `INCORRETA` e `TIMEOUT` são apresentados separadamente; timeout não é classificado como corrupção. Eventos POSSE repetidos com o mesmo pedido são deduplicados, enquanto falhas independentes no mesmo chunk continuam a contar como eventos separados. Linhas inválidas e ficheiros ausentes tornam a leitura inconclusiva. Zero eventos observados significa apenas que não há eventos no log fornecido, não que nenhuma falha ocorreu.

## ArquivoCheck — relatório offline

O ArquivoCheck analisa cópias estáveis dos ficheiros do ensaio, exclusivamente em leitura. Não inicia serviços, não altera o catálogo e não envia DELETE.

### CLI

A partir do módulo `tpf-lider`, depois de compilar (`mvn compile`):

```powershell
java "-Dtpf.r=3" -cp target/classes tpf.ArquivoCheck pastaLider dados-replica-r1 dados-replica-r2 dados-replica-r3
java "-Dtpf.r=3" "-Dtpf.arquivocheck.eventos-completos=true" -cp target/classes tpf.ArquivoCheck pastaLider dados-replica-r1 dados-replica-r2 dados-replica-r3 falhas.txt
```

Sintaxe: `ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]`. Indicar pelo menos uma pasta de réplica, com nome `dados-replica-<id>`. O ficheiro opcional de falhas chama-se `falhas.txt` e deve ser o último argumento. Cada linha contém `replicaId;instante` (instante ISO-8601, por exemplo `r1;2026-01-01T00:00:00Z`).

- `-Dtpf.r=N`: fator R efetivo no final do ensaio, incluindo alterações por `/config r`. Se estiver ausente ou inválido, a secção de replicação fica inconclusiva; as restantes continuam.
- `-Dtpf.arquivocheck.eventos-completos=true`: declarar somente quando o histórico de referência está integral e corresponde ao ponto de corte do log de referência. Por defeito é `false`.

Os modos legados continuam disponíveis:

```powershell
java -cp target/classes tpf.ArquivoCheck --durabilidade logReferencia logFinal eventosReferencia --eventos-completos
java -cp target/classes tpf.ArquivoCheck --replicacao catalogo.txt 3 dados-replica-r1 dados-replica-r2
```

A opção `--eventos-completos` no modo isolado é facultativa, com a mesma condição de completude.

### Evidências por secção

| Secção | Entradas |
|---|---|
| 1. Durabilidade | `pastaLider/registos-referencia.log`, `pastaLider/registos.log`, `pastaLider/eventos-referencia.txt` e declaração de completude |
| 2. Replicação final | `pastaLider/catalogo.txt`, pastas das réplicas (`chunks/`) e R efetivo |
| 3. Ocupação | `quota-bytes.txt` e ficheiros das pastas das réplicas |
| 4. Reparações | `pastaLider/eventos-lider.txt` e `falhas.txt` opcional |
| 5. Zero-knowledge | `pastaLider/registos-referencia.log` e ficheiros das réplicas |
| 6. Integridade | `pastaLider/eventos-lider.txt` |

Guardar os logs de referência fora da pasta do líder antes de simular perda do disco e restaurá-los com os nomes indicados antes da análise. Os dados devem representar pontos de corte conhecidos; para replicação e ocupação, usar imagens finais estáveis. Zero-knowledge procura sequências UTF-8 de nove code points dos registos de referência; não avalia novos registos ausentes dessa referência nem constitui uma prova criptográfica.

### Reparações: evidência observada e resultados confirmados

Sem `falhas.txt` (ou se não puder ser lido), a atribuição por falha e o tempo de deteção ficam indisponíveis. O relatório continua a mostrar cada transição MORTA legível, com réplica e instante, e cada ciclo identificado por `REPARACAO_INICIO`, incluindo o identificador, chunk, início, fim, resultado observado e duração. Os eventos STORE e ACK sintaticamente identificáveis são apresentados com os dados observados, incluindo duplicados e contradições. Eventos sem início correspondente aparecem separadamente como evidência inconclusiva.

A duração observada de um ciclo é `REPARACAO_FIM.instante - REPARACAO_INICIO.instante`, não o intervalo até ao último ACK. Se faltar o fim, anteceder o início ou os limites forem ambíguos, a duração é indisponível. O último ACK correlacionado é mostrado separadamente. Um ciclo pode ter duração observável e continuar inconclusivo por outras contradições.

Um ciclo inválido não entra na contagem de ciclos completos confirmados nem na contagem de chunks distintos com ACK em ciclos válidos. Um ciclo parcial válido com ACK pode contar como chunk com uma cópia confirmada, mas não como ciclo completo. Com `falhas.txt`, a análise por falha mantém-se e os ACK de ciclos inválidos não são usados para confirmar chunks reparados.

Uma indicação `INCONCLUSIVA` significa que não há evidência suficiente para confirmar a métrica, não que o valor seja zero. As secções são executadas independentemente. A presença de um ficheiro e o seu SHA-256 correto não substituem a autenticação AES-GCM; um TIMEOUT também não comprova corrupção.

## Falhas deliberadas

As falhas de ensaio são desligadas por omissão e ativadas individualmente com uma propriedade JVM `-Dtpf.falhaN=true`. Apenas uma falha pode estar ativa em cada processo; valores inválidos ou ativações simultâneas são rejeitados no arranque. Ative a propriedade no processo indicado:

| Propriedade | Processo | Comportamento injetado |
|---|---|---|
| `tpf.falha1` | Líder | A reserva de espaço não incrementa o total reservado. |
| `tpf.falha2` | Líder | O chunkId é calculado sobre o conteúdo em claro, em vez do ciphertext. |
| `tpf.falha3` | Réplica | O ACK de STORE é enviado antes da validação da cópia existente ou da sua persistência. |
| `tpf.falha4` | Líder | A decisão de reparação ignora cópias SUSPEITA e conta apenas réplicas VIVA. |
| `tpf.falha5` | Líder | A recuperação escolhe o primeiro manifesto válido recebido, não necessariamente o de versão mais alta. |
| `tpf.falha6` | Líder | O nonce de cifragem é fixado a zero; o salt continua aleatório. |

Exemplo de opção JVM para ensaiar a Falha 2 no líder: `-Dtpf.falha2=true`. Para a Falha 3, a opção deve ser configurada na JVM da réplica. A Falha 6 demonstra a violação da política de nonce da ficha; como o salt continua aleatório, este ensaio não afirma reutilização do mesmo nonce sob a mesma chave AES.

### Preparação isolada dos ensaios no Windows

Na raiz `Sprints/tpf-lider-sprint3`, `scripts/New-E204Trial.ps1 -Name <nome>` cria uma pasta fora do repositório, com diretórios separados para o líder, a recuperação, as réplicas, as evidências e os resultados. A pasta já existente é sempre recusada.

Depois de preparar e executar o cenário dentro dessa área isolada, `scripts/Prepare-E204Recovery.ps1 -TrialRoot <pasta-do-ensaio>` copia de `lider/dados-lider` para `recuperacao/dados-lider` apenas `master.key` e `replicas.txt`. A cópia é validada por SHA-256; a pasta de origem não é apagada nem alterada. O primeiro processo do líder usa `lider` como diretório de trabalho e o processo de recuperação usa `recuperacao`; as réplicas usam a pasta `replicas` como `tpf.replicaBaseDir`. Estes scripts apenas preparam pastas e ficheiros, não iniciam processos nem produzem medições.
