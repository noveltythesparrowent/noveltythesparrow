// Real server, real Postgres; only .env loading and outgoing mail are stubbed
const Module = require('module'); const load = Module._load;
Module._load = function (name, ...r) {
  if (name === 'dotenv') return { config(){} };
  if (name === 'nodemailer') return { createTransport: () => ({ verify(cb){ cb && cb(null,true); return Promise.resolve(true); }, sendMail: async()=>({}) }) };
  return load.call(this, name, ...r);
};
Object.assign(process.env, { VERCEL:'1', NODE_ENV:'test', JWT_SECRET:'t'.repeat(40), SESSION_SECRET:'s'.repeat(40), DATABASE_URL: process.env.TEST_DB_URL || 'postgres://app_owner@127.0.0.1:55432/pos' });
const errors = []; console.log = console.warn = () => {}; console.error = (...a) => errors.push(a.map(x => x && x.message ? x.message : String(x)).join(' ').slice(0,200));
module.exports = { errors, load: root => require(root + '/server.js') };
