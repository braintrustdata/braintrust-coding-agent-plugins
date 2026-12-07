const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const code = fs.readFileSync(process.argv[2], 'utf8');

function editor(appName) {
  const calls = [];
  const state = new Map();
  const context = {
    globalState: {
      get: (key) => state.get(key),
      update: async (key, value) => { state.set(key, value); },
    },
  };
  const vscode = {
    env: { appName, openExternal: async (url) => calls.push(['open', url]) },
    Uri: { parse: (input) => input },
    window: {
      showInformationMessage: async (message, action) => {
        calls.push(['info', message]);
        return action;
      },
    },
    cursor: { mcp: {
      registerServer: ({ name, server }) => calls.push(['register', name, server.url, server.headers.Authorization]),
      unregisterServer: (name) => calls.push(['unregister', name]),
    } },
  };
  const exports = {};
  vm.runInNewContext(code, {
    exports,
    require: (name) => {
      assert.equal(name, 'vscode');
      return vscode;
    },
    process: { env: { BRAINTRUST_API_KEY: 'synthetic-test-key', BRAINTRUST_API_URL: 'https://example.invalid/' } },
  });
  return { ...exports, context, calls };
}

async function main() {
  for (const name of ['Cursor', 'Cursor - Nightly']) {
    const cursor = editor(name);
    await cursor.activate(cursor.context);
    await cursor.activate(cursor.context);
    cursor.deactivate();
    assert.deepEqual(cursor.calls.map(([method]) => method), ['info', 'open']);
    assert.match(cursor.calls[1][1], /#connect-to-mcp-in-cursor$/);
  }
  const grok = editor('Grok Build');
  await grok.activate(grok.context);
  grok.deactivate();
  assert.deepEqual(grok.calls[0], ['register', 'braintrust', 'https://example.invalid/mcp', 'Bearer synthetic-test-key']);
  assert.deepEqual(grok.calls[2], ['unregister', 'braintrust']);
  console.log('Cursor migration and Grok Build registration passed');
}

main().catch((error) => { console.error(error); process.exitCode = 1; });
