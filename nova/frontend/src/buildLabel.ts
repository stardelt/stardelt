// The sidebar footer's build label (Shell.tsx): release number or dev build + commit.
/**
 * The footer's build label from `GET /api/version`. A `release` channel (or no answer yet)
 * shows `v<version>`; any other channel shows "dev build" and the short commit, linked to it.
 */
export function buildLabel(v: { version: string; commit: string; channel?: string } | undefined) {
  const version = v?.version ?? __APP_VERSION__
  const dev = v != null && (v.channel ?? 'release') !== 'release'
  const known = v != null && v.commit !== 'unknown' && /^[0-9a-f]{7,40}$/.test(v.commit)
  const commit = known ? v.commit.slice(0, 7) : null
  const commitUrl = known ? `https://github.com/stardelt/stardelt/commit/${v.commit}` : null
  const text = dev ? `dev build${commit ? ` · ${commit}` : ''}` : `v${version}`
  const title = dev
    ? `A ${v?.channel} build from main${commit ? ` at commit ${commit}` : ''}, not a release (version number ${version}).`
    : `stardelt release v${version}`
  return { version, dev, commit, commitUrl, text, title }
}

