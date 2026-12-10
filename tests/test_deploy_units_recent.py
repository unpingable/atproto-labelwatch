"""Recent-observatory unit examples carry the required gates and bounds."""
from __future__ import annotations

from pathlib import Path

import pytest

DEPLOY = Path(__file__).resolve().parents[1] / 'deploy'
SERVICES = ['labelwatch-recent-collect.service', 'labelwatch-recent-maintain.service',
            'labelwatch-recent-product.service']
HARDENING = {'NoNewPrivileges': 'yes', 'ProtectSystem': 'strict', 'KillMode': 'control-group',
             'User': 'labelwatch', 'EnvironmentFile': '/etc/labelwatch-recent.env',
             'ReadWritePaths': '/REPLACE_WITH_ADMITTED_RECENT_ROOT'}
REQUIRED = ['MemoryMax', 'CPUQuota', 'TimeoutStartSec', 'TimeoutStopSec',
            'LogRateLimitIntervalSec', 'LogRateLimitBurst']


def parse(name):
    """systemd units allow repeated keys; keep every value."""
    sections: dict[str, dict[str, list[str]]] = {}
    current = None
    for raw in (DEPLOY / name).read_text().replace('\\\n', ' ').splitlines():
        line = raw.strip()
        if not line or line.startswith('#'):
            continue
        if line.startswith('['):
            current = sections.setdefault(line.strip('[]'), {})
            continue
        key, _, value = line.partition('=')
        current.setdefault(key, []).append(value)
    return sections


@pytest.mark.parametrize('name', SERVICES)
def test_service_gates_and_hardening(name):
    unit = parse(name)
    assert unit['Unit']['ConditionPathExists'] == ['!/etc/labelwatch-operator-safe-hold',
                                                   '/etc/labelwatch-recent-qualified-activation']
    service = unit['Service']
    for key, value in HARDENING.items():
        assert service[key] == [value], key
    for key in REQUIRED:
        assert service.get(key), key
    assert '/opt/labelwatch/releases/' in service['ExecStart'][0]
    assert '--store ${LABELWATCH_RECENT_STORE}' in service['ExecStart'][0]


def test_collect_and_maintain_serialise_on_unit_lock():
    collect = parse('labelwatch-recent-collect.service')['Service']
    maintain = parse('labelwatch-recent-maintain.service')['Service']
    assert collect['Type'] == maintain['Type'] == ['oneshot']
    assert collect['ExecStart'][0].startswith('/usr/bin/flock -n -E 75 ${LABELWATCH_RECENT_ADMITTED_ROOT}/units.lock ')
    assert collect['SuccessExitStatus'] == ['75'] and collect['Restart'] == ['no']
    assert maintain['ExecStart'][0].startswith('/usr/bin/flock -w 120 ${LABELWATCH_RECENT_ADMITTED_ROOT}/units.lock ')
    assert 'recent_maintain.py' in maintain['ExecStart'][0]
    assert 'recent_collect.py' in collect['ExecStart'][0] and '--network' in collect['ExecStart'][0]
    assert "'duckdb':'1.4.3','pyarrow':'22.0.0'" in collect['ExecStartPre'][0]


def test_timers():
    collect = parse('labelwatch-recent-collect.timer')['Timer']
    assert collect['OnCalendar'] == ['*-*-* *:00/2:00 UTC']
    assert collect['Persistent'] == ['false'] and collect['RandomizedDelaySec'] == ['15']
    assert collect['Unit'] == ['labelwatch-recent-collect.service']
    maintain = parse('labelwatch-recent-maintain.timer')['Timer']
    assert maintain['OnCalendar'] == ['*-*-* 00:05:00 UTC'] and maintain['Persistent'] == ['true']
    assert 'RandomizedDelaySec' not in maintain
    assert maintain['Unit'] == ['labelwatch-recent-maintain.service']


def test_env_example_names_every_storage_setting():
    keys = {line.split('=', 1)[0] for line in (DEPLOY / 'labelwatch-recent.env.example').read_text().splitlines()
            if line and not line.startswith('#')}
    assert {'LABELWATCH_RECENT_ADMITTED_ROOT', 'LABELWATCH_RECENT_STORE', 'LABELWATCH_RECENT_RESERVES',
            'LABELWATCH_RECENT_MIN_FREE_INODES', 'LABELWATCH_RECENT_WINDOW_DAYS',
            'LABELWATCH_RECENT_ROSTER'} <= keys
    assert 'LABELWATCH_RECENT_RESERVES_OVERRIDE_ACK' not in keys


def test_env_example_reserves_parse():
    import json
    line = next(l for l in (DEPLOY / 'labelwatch-recent.env.example').read_text().splitlines()
                if l.startswith('LABELWATCH_RECENT_RESERVES='))
    value = json.loads(line.split('=', 1)[1])
    assert value and all(set(e) == {'mount', 'bytes'} for e in value)
    assert not any(e['mount'] == '/data' for e in value)


@pytest.mark.parametrize('name,families', [
    ('labelwatch-recent-collect.service', 'AF_UNIX AF_INET AF_INET6'),
    ('labelwatch-recent-product.service', 'AF_UNIX AF_INET AF_INET6'),
    ('labelwatch-recent-overview.service', 'AF_UNIX AF_INET AF_INET6'),
    ('labelwatch-recent-maintain.service', 'AF_UNIX')])
def test_syscall_capability_and_address_family_sandbox(name, families):
    service = parse(name)['Service']
    assert service['CapabilityBoundingSet'] == ['']
    assert service['RestrictAddressFamilies'] == [families]
    assert service['SystemCallFilter'] == ['@system-service']


def test_maintain_has_no_network():
    assert parse('labelwatch-recent-maintain.service')['Service']['IPAddressDeny'] == ['any']


def _env():
    return dict(line.split('=', 1) for line in (DEPLOY / 'labelwatch-recent.env.example').read_text().splitlines()
                if line and not line.startswith('#'))


def _seconds(value):
    return int(value[:-1]) if value.endswith('s') else int(value)


def test_round_deadline_fits_collect_timeout_and_stale_exceeds_it():
    env = _env()
    service = parse('labelwatch-recent-collect.service')['Service']
    start, stop = _seconds(service['TimeoutStartSec'][0]), _seconds(service['TimeoutStopSec'][0])
    round_s, stale = int(env['LABELWATCH_RECENT_ROUND_SECONDS']), int(env['LABELWATCH_RECENT_STALE_SECONDS'])
    assert (start, stop) == (45, 5)
    assert 0 < round_s <= 30 and start >= round_s + 10
    assert stale > start


def test_network_egress_rules():
    collect = parse('labelwatch-recent-collect.service')['Service']
    assert collect['IPAddressDeny'] == ['link-local multicast localhost 10.0.0.0/8 172.16.0.0/12 '
                                        '192.168.0.0/16 100.64.0.0/10 fc00::/7']
    assert collect['IPAddressAllow'] == ['127.0.0.53/32']
    for name in ('labelwatch-recent-overview.service', 'labelwatch-recent-maintain.service'):
        assert parse(name)['Service']['IPAddressDeny'] == ['any'], name
    product = parse('labelwatch-recent-product.service')['Service']
    assert product['IPAddressDeny'] == ['link-local multicast 10.0.0.0/8 172.16.0.0/12 '
                                        '192.168.0.0/16 100.64.0.0/10 fc00::/7']
    assert product['IPAddressAllow'] == ['localhost']


def test_product_enables_advertised_handle_lookup():
    # The public /lookup form offers "Account DID or handle"; without --resolve-handles every
    # handle answers 409. Production ran this way after the 2026-12-09 reboot.
    exec_start = parse('labelwatch-recent-product.service')['Service']['ExecStart'][0]
    assert '--resolve-handles' in exec_start.split()


def test_docs_state_the_committed_roster_size():
    import json
    count = json.loads((DEPLOY / 'roster-epoch2-seed.json').read_text())['count']
    assert count == 580
    for name in ('README-recent.md', 'labelwatch-recent.env.example'):
        text = (DEPLOY / name).read_text()
        assert '~584' not in text and str(count) in text, name


def test_product_is_enabled_at_boot():
    """The public product must return after a reboot; a static unit cannot be enabled."""
    unit = parse('labelwatch-recent-product.service')
    assert unit['Install']['WantedBy'] == ['multi-user.target']
    assert '/etc/labelwatch-recent-qualified-activation' in unit['Unit']['ConditionPathExists']
    assert '!/etc/labelwatch-operator-safe-hold' in unit['Unit']['ConditionPathExists']


def test_rollback_removes_product_boot_link():
    text = (DEPLOY / 'CUTOVER-PLAN.md').read_text()
    assert 'systemctl disable --now labelwatch-recent-product.service' in text
