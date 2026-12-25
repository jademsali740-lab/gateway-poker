# Gateway poker

_Projet réalisé avec l'aide d'une IA._

Point d'entrée unique des joueurs : elle authentifie, limite, route et diffuse en temps réel.

    joueur --WebSocket--> gateway --> service (table.action, lobby.list)
                             ^               |
                             +--- Redis <----+   diffusion à toutes les instances

## Lancer

    npm install
    npm test
    npm run load                                    # test de charge
    JWT_SECRET=dev DEMO_TOKEN=1 npm start           # affiche un jeton de test
    JWT_SECRET=dev REDIS_HOST=127.0.0.1 npm start   # avec Redis

## Protocole

    {"type":"auth","token":"..."}                    premier message obligatoire
    {"type":"subscribe","channel":"table:paris"}
    {"type":"call","id":1,"route":"table.action","payload":{"table":"paris","action":"raise","amount":300}}

## Choix techniques

- **Jeton dans le premier message**, pas dans l'URL : une URL finit dans les logs.
- **Rate limit par joueur**, pas par connexion. Limite : le compteur est local à chaque instance.
- **Un abonnement Redis par canal et par instance**, puis diffusion locale : le message n'est sérialisé qu'une fois.
- **Client trop lent coupé** : sinon sa file d'attente remplirait la mémoire.
- **Canal `player:<id>` privé** : seul ce joueur peut s'y abonner.
- **Redis Pub/Sub ne garde pas les messages**. Après une coupure, le client doit recharger l'état de la table. Redis Streams permettrait le rejeu.

## Mesures

Machine à 2 cœurs, clients de test compris, 300 joueurs, 6 par table, 10 s :

| Broker | Actions reçues | Messages envoyés | p50 / p99 | Perdus |
| --- | --- | --- | --- | --- |
| Mémoire | 2 998/s | 20 988/s | 0,6 / 3,6 ms | 0 |
| Redis | 1 999/s | 13 992/s | 0,8 / 3,6 ms | 0 |

## Reste à faire pour la production

Reconnexion Redis sans redémarrage, rate limit partagé, vrais services derrière le routeur, image Docker et déploiement AWS.
