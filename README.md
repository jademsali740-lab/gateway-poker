# gateway-poker

> Projet réalisé avec l'aide de Claude, une IA d'Anthropic.

[![CI](https://github.com/jademsali740-lab/gateway-poker/actions/workflows/ci.yml/badge.svg)](https://github.com/jademsali740-lab/gateway-poker/actions/workflows/ci.yml)

Gateway WebSocket temps réel pour des tables de poker, en Node.js et TypeScript. Elle authentifie les joueurs, limite leur débit, transmet leurs actions au service de tables et diffuse les événements à toute la table, même si les joueurs sont connectés à des instances différentes.

## Essayer en une minute

Node.js 22.18 ou plus récent, sans Docker ni Redis :

```sh
npm install
npm run demo    # 2 gateways, 1 table, 3 joueurs
npm test
```

Avec Redis et deux instances : `docker compose up --build` (ports 8081 et 8082).

## Architecture

```mermaid
flowchart LR
  A[Alice] <-->|WebSocket| G1[Gateway 1]
  B[Bob] <-->|WebSocket| G2[Gateway 2]
  G1 & G2 -->|actions| R[(Redis pub/sub)]
  R -->|actions| T[Service de tables]
  T -->|événements numérotés| R
  R -->|événements| G1 & G2
```

La gateway ne garde aucun état de jeu : on peut en ajouter ou en redémarrer une sans perdre une partie. Le service de tables fourni est un remplaçant minimal, qui numérote et diffuse les actions sans connaître les règles du poker.

| Fichier | Rôle |
| --- | --- |
| `src/gateway.ts` | Serveur HTTP, authentification avant l'upgrade, arrêt propre |
| `src/connection.ts` | Cycle de vie d'un joueur connecté et traitement de ses messages |
| `src/hub.ts` | Un seul abonnement par table et par instance |
| `src/bus.ts` | Pub/sub, en mémoire ou avec Redis |
| `src/rate-limiter.ts` | Token bucket par joueur |
| `src/protocol.ts` | Format et validation des messages |

## Protocole

Le token JWT (HS256, avec `sub` et `exp`) passe par `Authorization: Bearer <token>`, ou par le sous-protocole `bearer, <token>` depuis un navigateur.

```jsonc
// Client vers gateway
{ "type": "join",  "id": "1", "tableId": "t1" }
{ "type": "act",   "id": "2", "tableId": "t1", "action": { "kind": "raise", "amount": 200 } }
{ "type": "leave", "id": "3", "tableId": "t1" }

// Gateway vers client
{ "type": "ok", "id": "1" }
{ "type": "error", "id": "2", "code": "not_joined" }
{ "type": "event", "tableId": "t1", "seq": 1, "playerId": "alice", "action": { "kind": "raise", "amount": 200 } }
```

`ok` sur une action veut dire « transmise au service de tables », pas « valide selon les règles ».

## Choix techniques

- **L'identité vient du token.** Un message qui contient un `playerId` est refusé.
- **La limite suit le joueur, pas la connexion.** Ouvrir plusieurs onglets ou se reconnecter ne donne pas plus de messages. Un client qui insiste est déconnecté.
- **Un client lent est déconnecté** au-delà d'un certain volume en attente, pour qu'il ne remplisse pas la mémoire de tous les autres.
- **Pas de file d'attente si Redis tombe.** L'action échoue tout de suite : rejouer un « call » plusieurs secondes plus tard serait pire.
- **Les événements sont numérotés par table,** ce qui permet au client de détecter un message manqué.

## Performances

`npm run bench -- <actions/s> <tables> <secondes>`

600 joueurs sur 100 tables pendant 6 secondes. Bus en mémoire, client et serveur dans le même processus, machine virtuelle à 4 cœurs (Xeon 2,1 GHz) :

| Actions/s | Messages livrés/s | Perdus | p50 | p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 000 | 6 991 | 0 | 4,5 ms | 7,5 ms |
| 3 000 | 20 974 | 0 | 5,3 ms | 8,6 ms |
| 5 000 | 34 951 | 0 | 6,4 ms | 31,4 ms |
| 8 000 | 55 934 | 0 | 17,9 ms | 75,4 ms |

Ces chiffres ne mesurent ni Redis ni un vrai réseau. L'outil envoie les actions par lots toutes les 5 ms environ, ce qui compte dans la latence.

## Limites connues

- Redis pub/sub livre un message au plus une fois. Un joueur qui se reconnecte doit redemander l'état de la table, ce que ce projet ne fournit pas. Redis Streams permettrait de rejouer les événements manqués.
- La limite de débit est propre à chaque instance : un joueur connecté à deux gateways a deux quotas.
- Un seul service de tables doit tourner à la fois. Il faudrait répartir les tables entre plusieurs services pour aller plus loin.
- Tout joueur authentifié peut suivre une table. Le droit d'y jouer est à vérifier par le service de tables.
- `/metrics` n'est pas protégé et ne doit pas être exposé sur Internet.

## Configuration

| Variable | Défaut | |
| --- | --- | --- |
| `JWT_SECRET` | obligatoire | 32 caractères minimum |
| `REDIS_URL` | vide | Sans Redis, une seule instance |
| `PORT` | `8080` | |
| `RATE_PER_SECOND` / `RATE_BURST` | `10` / `20` | Limite par joueur |
| `HEARTBEAT_MS` | `30000` | |
| `MAX_BUFFERED_BYTES` | `1048576` | Seuil de client lent |
| `LOG_LEVEL` | `info` | |

Supervision : `/healthz`, `/readyz` et `/metrics` (Prometheus).
