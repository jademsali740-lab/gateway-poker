/** Démo scénarisée : lance la gateway et joue un scénario avec de vrais clients WebSocket. */
import { once } from 'node:events';
import { WebSocket } from 'ws';
import { MemoryBroker } from '../src/broker.ts';
import { createGateway } from '../src/gateway.ts';
import { sign } from '../src/jwt.ts';
import { demoRouter } from '../src/services.ts';

const SECRET = 'demo';
const gateway = createGateway({
  secret: SECRET, broker: new MemoryBroker(), router: demoRouter(),
  ratePerSecond: 2, burst: 5, authTimeoutMs: 1000,
});
const port = await gateway.listen(0);

type Msg = Record<string, any>;
const step = (title: string, detail: string) => console.log(`\n▶ ${title}\n   ${detail}`);
const wait = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function client(id?: string) {
  const socket = new WebSocket(`ws://localhost:${port}`);
  const inbox: Msg[] = [];
  socket.on('message', (data) => inbox.push(JSON.parse(data.toString())));
  await once(socket, 'open');
  const closed = new Promise<number>((resolve) => socket.on('close', (code) => resolve(code)));
  const next = async (match: (m: Msg) => boolean): Promise<Msg> => {
    for (let i = 0; i < 400; i++) {
      const at = inbox.findIndex(match);
      if (at >= 0) return inbox.splice(at, 1)[0]!;
      await wait(5);
    }
    throw new Error('Message attendu non reçu');
  };
  if (id) {
    socket.send(JSON.stringify({ type: 'auth', token: sign(id, SECRET) }));
    await next((m) => m.type === 'ready');
  }
  return { socket, next, closed, send: (m: Msg) => socket.send(JSON.stringify(m)) };
}

// 1. Un client sans jeton est refusé.
const intrus = await client();
intrus.send({ type: 'subscribe', channel: 'table:paris' });
step('1. Un client sans jeton essaie de s’abonner', `connexion fermée avec le code ${await intrus.closed}`);

// 2. Trois joueurs s'authentifient.
const alice = await client('alice');
const bob = await client('bob');
const eve = await client('eve');
step('2. Alice, Bob et Eve s’authentifient avec un jeton signé', 'ready reçu pour les trois joueurs');

// 3. Bob suit la table.
bob.send({ type: 'subscribe', id: 1, channel: 'table:paris' });
await bob.next((m) => m.id === 1);
step('3. Bob s’abonne au canal table:paris', 'abonnement confirmé');

// 4. Alice relance : Bob reçoit l'action.
const start = performance.now();
alice.send({ type: 'call', id: 1, route: 'table.action', payload: { table: 'paris', action: 'raise', amount: 300 } });
const event = await bob.next((m) => m.type === 'event');
const ms = (performance.now() - start).toFixed(1);
step('4. Alice relance de 300 à la table paris', `Bob reçoit l’événement en ${ms} ms : ${JSON.stringify(event.data)}`);

// 5. Eve tente de lire le canal privé d'Alice.
eve.send({ type: 'subscribe', id: 2, channel: 'player:alice' });
const refus = await eve.next((m) => m.id === 2);
step('5. Eve essaie de lire le canal privé d’Alice', `refusé : ${refus.code}`);

// 6. Alice envoie sept requêtes d'affilée : la limite de débit s'applique.
for (let id = 10; id < 17; id++) alice.send({ type: 'call', id, route: 'lobby.list' });
const statuts: string[] = [];
for (let id = 10; id < 17; id++) {
  const m = await alice.next((x) => x.id === id);
  statuts.push(m.type === 'result' ? 'accepté' : `refusé (${m.code})`);
}
step('6. Alice envoie sept requêtes d’affilée', statuts.join(', '));

// 7. Un message mal formé ne coupe pas la connexion.
alice.socket.send('{oups');
const erreur = await alice.next((m) => m.type === 'error');
step('7. Alice envoie un message mal formé', `erreur ${erreur.code}, connexion encore ouverte : ${alice.socket.readyState === WebSocket.OPEN}`);

// 8. Compteurs de la gateway.
step('8. Compteurs de la gateway', Object.entries(gateway.metrics).map(([k, v]) => `${k}=${v}`).join('  '));

for (const c of [alice, bob, eve]) c.socket.close();
await gateway.close();
console.log('\nFin de la démo.');
process.exit(0);
