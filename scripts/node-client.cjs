const assert = require('node:assert/strict');
const {Client} = require('../vendor/node_modules/pg');

async function main() {
  const client = new Client({host: '127.0.0.1', port: Number(process.argv[2]), user:'local', database:'local'});
  await client.connect();
  const passed = [];
  try {
    assert.equal((await client.query('select 9 as n')).rows[0].n, '9');
    passed.push('simple query');
    for (const value of [7, 13]) {
      const r = await client.query({name:'add', text:'select $1::integer + 2 as n', values:[value]});
      assert.equal(r.rows[0].n, String(value+2));
    }
    passed.push('named prepared statement reused');
    const hostile = "a'; delete from driver_test; --";
    assert.equal((await client.query('select $1::text as value', [hostile])).rows[0].value,hostile);
    passed.push('quoted text parameter');
    await client.query('begin');
    await client.query('insert into driver_test values(2)');
    await client.query('rollback');
    assert.equal((await client.query('select count(*) as n from driver_test')).rows[0].n,'1');
    passed.push('rollback');
    await assert.rejects(client.query('select * from missing_table'), {code:'42P01'});
    assert.equal((await client.query('select 1 as n')).rows[0].n,'1');
    passed.push('SQLSTATE and connection recovery');
  } finally { await client.end(); }
  console.log(JSON.stringify(passed));
}
main().catch(e=>{console.error(e);process.exitCode=1;});

