const DISPLAY_PREFERENCES_KEY = 'exec-mcp-webui:display-preferences:v1';
const displayPreferenceNames = ['format', 'wrap', 'group'];

function readDisplayPreferences() {
  try {
    const saved = JSON.parse(globalThis.localStorage?.getItem(DISPLAY_PREFERENCES_KEY) ?? 'null');
    if (!saved || typeof saved !== 'object' || Array.isArray(saved)) return {};
    return Object.fromEntries(displayPreferenceNames
      .filter(name => typeof saved[name] === 'boolean')
      .map(name => [name, saved[name]]));
  } catch {
    // Storage may be unavailable (for example, in a restricted browser context).
    return {};
  }
}

export function saveDisplayPreferences(state) {
  try {
    globalThis.localStorage?.setItem(DISPLAY_PREFERENCES_KEY, JSON.stringify(
      Object.fromEntries(displayPreferenceNames.map(name => [name, state[name]]))
    ));
  } catch {
    // Keep the WebUI usable when browser storage is disabled or full.
  }
}

export const state = {
  data: null, view: 'activity', filter: 'all', pool: '', agent: '', session: '',
  format: true, wrap: false, group: false, ...readDisplayPreferences(),
  clearing: false, acking: new Set(),
};

// Keep the existing read-only view/test surface while request and pagination
// state lives exclusively in its respective controller.
export function attachPaginationState(activity, inbox) {
  const selectors = {
    inboxCursors: () => inbox.cursors, inboxPageIndex: () => inbox.pageIndex,
    inboxLoading: () => inbox.loading, refreshing: () => inbox.refreshing,
    refreshPending: () => inbox.refreshPending, refreshEpoch: () => inbox.refreshEpoch,
    activityCursors: () => activity.cursors, activityPageIndex: () => activity.pageIndex,
    activityNextBeforeId: () => activity.nextBeforeId,
    activityLoading: () => activity.loading, activityEpoch: () => activity.epoch,
  };
  for (const [name, get] of Object.entries(selectors)) {
    Object.defineProperty(state, name, {get, enumerable: true});
  }
}
