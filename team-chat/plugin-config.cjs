'use strict';

// Public release URL supplied by the publisher after approval/publication on 15.12.2026.
const TEAM_PLUGIN_URL = 'https://chatgpt.com/plugins/plugin_asdk_app_6af1518cea7c8191984a4567619dd69e';
function publishedPluginUrl(value) {
  try {
    const url = new URL(value);
    return url.protocol === 'https:' && url.hostname === 'chatgpt.com' && !url.port && !url.username && !url.password && /^\/plugins\/plugin_[A-Za-z0-9_-]+$/.test(url.pathname) && !url.search && !url.hash ? url.href : null;
  } catch { return null; }
}
const teamPluginUrl = (env = process.env) => publishedPluginUrl(env.TEAM_CHAT_PLUGIN_URL) || TEAM_PLUGIN_URL;
module.exports = { TEAM_PLUGIN_URL, publishedPluginUrl, teamPluginUrl };
