import { mkdtemp, realpath, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  createFirstMessageBootstrapSessionBinder,
  createFirstMessageBootstrapSummarySender,
} from '../../../src/bot/channel.js';
import type { ChatMode } from '../../../src/bot/chat-mode-cache.js';
import { createDefaultProfileConfig } from '../../../src/config/profile-schema.js';
import { SessionCatalog } from '../../../src/session/catalog.js';
import { WorkspaceStore } from '../../../src/workspace/store.js';

describe('first-message bootstrap summary', () => {
  const cleanups: Array<() => Promise<void>> = [];

  afterEach(async () => {
    await Promise.all(cleanups.splice(0).map((cleanup) => cleanup()));
  });

  it('sends the summary once to the first received chat', async () => {
    const send = vi.fn().mockResolvedValue({ messageId: 'om_reply' });
    const sender = createFirstMessageBootstrapSummarySender('当前 Codex 对话摘要');

    await sender?.({
      channel: { send } as never,
      msg: {
        chatId: 'oc_first',
        messageId: 'om_first',
      } as never,
      chatMode: 'group',
    });
    await sender?.({
      channel: { send } as never,
      msg: {
        chatId: 'oc_second',
        messageId: 'om_second',
      } as never,
      chatMode: 'group',
    });

    expect(send).toHaveBeenCalledTimes(1);
    expect(send).toHaveBeenCalledWith(
      'oc_first',
      { markdown: '🟢 **Codex bridge 已启动**\n\n当前 Codex 对话摘要' },
      { replyTo: 'om_first' },
    );
  });

  it('replies in the same topic thread when the first message is in a topic chat', async () => {
    const send = vi.fn().mockResolvedValue({ messageId: 'om_reply' });
    const sender = createFirstMessageBootstrapSummarySender('summary');

    await sender?.({
      channel: { send } as never,
      msg: {
        chatId: 'oc_topic',
        messageId: 'om_topic',
        threadId: 'omt_1',
      } as never,
      chatMode: 'topic' satisfies ChatMode,
    });

    expect(send).toHaveBeenCalledWith(
      'oc_topic',
      { markdown: '🟢 **Codex bridge 已启动**\n\nsummary' },
      { replyTo: 'om_topic', replyInThread: true },
    );
  });

  it('binds the first received message to the startup workspace and Codex Desktop thread', async () => {
    const root = await mkdtemp(join(tmpdir(), 'bridge-bootstrap-test-'));
    const workspace = await realpath(root);

    const workspaces = new WorkspaceStore(join(root, 'workspaces.json'));
    const catalog = new SessionCatalog(join(root, 'catalog.json'));
    cleanups.push(async () => {
      await Promise.all([workspaces.flush(), catalog.flush()]);
      await rm(root, { recursive: true, force: true });
    });
    const profileConfig = createDefaultProfileConfig({
      agentKind: 'codex',
      accounts: {
        app: { id: 'cli_test', secret: '${APP_SECRET}', tenant: 'feishu' },
      },
      codex: { binaryPath: '/usr/local/bin/codex' },
    });
    const binder = createFirstMessageBootstrapSessionBinder({
      threadId: 'thread-current',
      workspace,
    });

    await binder?.({
      msg: {
        chatId: 'oc_first',
        messageId: 'om_first',
        senderId: 'ou_user',
      } as never,
      scope: 'oc_first',
      chatMode: 'p2p',
      workspaces,
      sessionCatalog: catalog,
      controls: {
        profile: 'codex',
        profileConfig,
        cfg: profileConfig,
        ownerRefreshState: 'unknown',
        knownChats: [],
      } as never,
      access: { ok: true, reason: 'owner' } as never,
    });

    expect(workspaces.cwdFor('oc_first')).toBe(workspace);
    const entry = catalog.entries().find((item) => item.scopeId === 'oc_first');
    expect(entry).toMatchObject({
      agentId: 'codex',
      cwdRealpath: workspace,
      threadId: 'thread-current',
      status: 'active',
    });

    await binder?.({
      msg: {
        chatId: 'oc_second',
        messageId: 'om_second',
        senderId: 'ou_user',
      } as never,
      scope: 'oc_second',
      chatMode: 'p2p',
      workspaces,
      sessionCatalog: catalog,
      controls: {
        profile: 'codex',
        profileConfig,
        cfg: profileConfig,
        ownerRefreshState: 'unknown',
        knownChats: [],
      } as never,
      access: { ok: true, reason: 'owner' } as never,
    });
    expect(workspaces.cwdFor('oc_second')).toBeUndefined();
  });
});
