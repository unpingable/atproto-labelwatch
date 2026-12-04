"""Public directory over labeler identities and bounded collector status."""

from unicodedata import normalize
from urllib.parse import quote, urlencode

from .recent_observations import _esc, _when, page_html

PAGE_SIZE = 50
STATUS = {
    'unstarted': 'Not started',
    'probing': 'Finding current position',
    'established': 'Established',
    'refused': 'Refused',
}
SORTS = {'name': 'Name or handle', 'did': 'DID', 'status': 'Collection status', 'poll': 'Last successful poll'}


def _search_text(value):
    return normalize('NFC', value.casefold())


def directory_html(seed, sources, profiles, query, sort, page, *, roster_available, seed_available, survey_available=False):
    roster = {did: {} for did in seed}
    roster.update((row['did'], row) for row in sources)
    needle = _search_text(query.lstrip('@'))
    entries = []
    for did, row in roster.items():
        profile = profiles.get(did, {})
        searchable = (did, profile.get('handle', ''), profile.get('displayName', ''), profile.get('description', ''))
        if any(needle in _search_text(field) for field in searchable):
            entries.append((did, row, profile))
    entries.sort(key=lambda entry: entry[0].casefold())
    if sort == 'name':
        entries.sort(key=lambda entry: (
            not bool(entry[2].get('handle')),
            (entry[2].get('displayName') or entry[2].get('handle') or entry[0]).casefold(),
        ))
    if sort == 'status':
        entries.sort(key=lambda entry: STATUS.get(entry[1].get('bootstrap'), 'Unknown'))
    if sort == 'poll':
        entries.sort(key=lambda entry: entry[1].get('last_observed') or '', reverse=True)

    start = (page - 1) * PAGE_SIZE
    rows = []
    for did, source, metadata in entries[start:start + PAGE_SIZE]:
        status = STATUS.get(source.get('bootstrap'), 'Unknown')
        poll = source.get('last_observed')
        reachability = 'Unavailable' if source.get('unavailable_since') else 'Unknown'
        if reachability == 'Unknown' and poll and poll >= (source.get('last_failure_at') or ''):
            reachability = 'Reached'
        profile = 'https://bsky.app/profile/' + quote(did, safe=':')
        handle = metadata.get('handle')
        name = metadata.get('displayName') or ('@' + handle if handle else did)
        identity = f'<a href="{_esc(profile)}">{_esc(name)}</a>'
        if handle and name != '@' + handle:
            identity += f'<br><span class="nz-muted">@{_esc(handle)}</span>'
        if name != did:
            identity += f'<br><small>{_esc(did)}</small>'
        if survey_available:
            link = '/survey?' + urlencode({'did': did})
            identity += f'<br><a href="{_esc(link)}">Observation history</a>'
        description = metadata.get('description') or 'Unavailable'
        rows.append(
            f'<tr><th scope="row">{identity}</th><td>{_esc(description)}</td>'
            f'<td>{_esc(status)}</td><td>{_esc(reachability)}</td><td>{_esc(_when(poll) if poll else "Unknown")}</td></tr>'
        )
    survey_link = '<p><a href="/survey">Ecosystem history</a></p>' if survey_available else ''
    options = ''.join(
        f'<option value="{key}"{" selected" if sort == key else ""}>{label}</option>'
        for key, label in SORTS.items()
    )
    body = (
        f'<h1>Labeler directory</h1>{survey_link}<p>Known public ATProto labelers. Open a labeler to see its Bluesky profile.</p>'
        '<p>Collection status describes Labelwatch’s attempts. An accepted poll can return an empty page.</p>'
        '<form action="/labelers"><label>Search name, handle, DID, or description'
        f'<input name="q" value="{_esc(query)}" maxlength="256"></label>'
        f'<label>Sort by<select name="sort">{options}</select></label><button>Search</button></form>'
    )
    if not seed_available:
        body += '<p>The configured carry-forward seed is unavailable.</p>'
    if not roster_available:
        body += '<p>The current enrollment roster is unavailable. Showing saved identities.</p>'
    body += f'<p>{len(entries):,} matching labelers</p>'
    if not rows:
        return page_html('Labeler directory · Labelwatch', body + '<p>No labelers on this page.</p>')
    body += (
        '<div class="table-wrap"><table><thead><tr><th scope="col">Labeler</th><th scope="col">Self-description</th>'
        '<th scope="col">Collection status</th><th scope="col">Reachability</th>'
        '<th scope="col">Last successful poll</th></tr></thead><tbody>'
        + ''.join(rows) + '</tbody></table></div>'
    )
    for label, target in (('Previous page', page - 1), ('Next page', page + 1)):
        if target > 0 and (target - 1) * PAGE_SIZE < len(entries):
            link = '/labelers?' + urlencode({'q': query, 'sort': sort, 'page': target})
            body += f'<p><a href="{_esc(link)}">{label}</a></p>'
    return page_html('Labeler directory · Labelwatch', body)
