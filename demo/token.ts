import { signToken } from '../src/auth.ts';

const [player] = process.argv.slice(2);
const secret = process.env.JWT_SECRET;
if (!player || !secret) {
  console.error('Usage: JWT_SECRET=... npm run --silent token -- <player>');
  process.exit(1);
}
console.log(await signToken(player, secret));
