"""Schema tests for agent registration keys (add_agent_key_functions.sql).

Throwaway Docker postgres only (Golden Rule #4).
"""
import hashlib
import uuid

import psycopg2.errors
import pytest

from tests.conftest import as_user, make_admin, make_user, make_volunteer


def _call(pg, uid, sql, args=()):
    pg.commit()
    as_user(pg, uid)
    with pg.cursor() as cur:
        cur.execute(sql, args)
        rows = cur.fetchall() if cur.description else None
    pg.commit()
    return rows


def _issue(pg, admin, label="RAT desktop"):
    return _call(pg, admin, "select rat.issue_agent_key(%s)", (label,))[0][0]


def _sha(key):
    return hashlib.sha256(key.strip().lower().encode()).hexdigest()


def test_shared_hash_vector(pg):
    # Same pair is asserted in picaloco_web lib/agentAuth.test.ts (hashAgentKey).
    key = "  123E4567-E89B-12D3-A456-426614174000 "
    want = "986c0dc956dc822b5d8f698661b9eb1ef880786ff9043c16744d2a420e99e9bb"
    with pg.cursor() as cur:
        cur.execute("select encode(sha256(convert_to(lower(btrim(%s)),'UTF8')),'hex')", (key,))
        assert cur.fetchone()[0] == want
    assert _sha(key) == want
    pg.rollback()


def _row_by_hash(pg, key):
    with pg.cursor() as cur:
        cur.execute("select id, key, key_hash, label, issued_by, revoked, revoked_at "
                    "from rat.agent_licenses where key_hash = %s", (_sha(key),))
        return cur.fetchone()


def test_issue_returns_key_stores_hash_only(pg):
    a = make_admin(pg)
    key = _issue(pg, a, "  Site A  ")
    assert str(uuid.UUID(key)) == key
    r = _row_by_hash(pg, key)
    assert r is not None
    assert r[1] is None and r[3] == "Site A" and str(r[4]) == a and r[5] is False


def test_issue_twice_differs(pg):
    a = make_admin(pg)
    assert _issue(pg, a) != _issue(pg, a)


@pytest.mark.parametrize("label", ["  ", "x" * 81])
def test_label_validation(pg, label):
    a = make_admin(pg)
    with pytest.raises(psycopg2.errors.InvalidParameterValue):
        _call(pg, a, "select rat.issue_agent_key(%s)", (label,))
    pg.rollback()


def test_agent_keys_never_returns_secret(pg):
    a = make_admin(pg)
    key = _issue(pg, a, "Listed")
    pg.commit()
    as_user(pg, a)
    with pg.cursor() as cur:
        cur.execute("select * from rat.agent_keys()")
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
    pg.rollback()
    assert cols == ["id", "label", "created_at", "issued_by_email", "last_used_at",
                    "revoked", "revoked_at"]
    mine = [r for r in rows if r[1] == "Listed"]
    assert mine and mine[0][3] == f"{a}@example.test"
    assert key not in str(rows)
    assert [r[2] for r in rows] == sorted((r[2] for r in rows), reverse=True)


def test_revoke_sets_fields_and_is_idempotent(pg):
    a = make_admin(pg)
    key = _issue(pg, a)
    rid = _row_by_hash(pg, key)[0]
    _call(pg, a, "select rat.revoke_agent_key(%s)", (rid,))
    r1 = _row_by_hash(pg, key)
    assert r1[5] is True and r1[6] is not None
    with pg.cursor() as cur:
        cur.execute("select revoked_by from rat.agent_licenses where id = %s", (rid,))
        assert str(cur.fetchone()[0]) == a
    _call(pg, a, "select rat.revoke_agent_key(%s)", (rid,))
    assert _row_by_hash(pg, key)[6] == r1[6]


def test_revoke_unknown_id_p0002(pg):
    a = make_admin(pg)
    with pytest.raises(psycopg2.errors.NoDataFound):
        _call(pg, a, "select rat.revoke_agent_key(%s)", (str(uuid.uuid4()),))
    pg.rollback()


def test_non_admin_refused(pg):
    for uid in (make_volunteer(pg, in_training=False), make_user(pg)):
        for sql, args in (("select rat.issue_agent_key('x')", ()),
                          ("select rat.revoke_agent_key(%s)", (str(uuid.uuid4()),)),
                          ("select * from rat.agent_keys()", ())):
            with pytest.raises(psycopg2.errors.InsufficientPrivilege):
                _call(pg, uid, sql, args)
            pg.rollback()


def test_old_plain_key_rows_untouched(pg):
    with pg.cursor() as cur:
        cur.execute("insert into rat.agent_licenses (key, label) values (gen_random_uuid(), 'old') returning key")
        k = cur.fetchone()[0]
    pg.commit()
    with pg.cursor() as cur:
        cur.execute("select key, key_hash from rat.agent_licenses where label='old' and key=%s", (k,))
        assert cur.fetchone() == (k, None)


def test_privileges(pg):
    with pg.cursor() as cur:
        for role in ("anon", "authenticated"):
            cur.execute("select has_table_privilege(%s, 'rat.agent_licenses', 'SELECT,INSERT,UPDATE,DELETE')", (role,))
            assert cur.fetchone()[0] is False
        cur.execute("select has_table_privilege('service_role', 'rat.agent_licenses', 'SELECT'), "
                    "has_table_privilege('service_role', 'rat.agent_licenses', 'UPDATE')")
        assert cur.fetchone() == (True, True)
        for fn in ("rat.issue_agent_key(text)", "rat.revoke_agent_key(uuid)", "rat.agent_keys()"):
            cur.execute("select has_function_privilege('anon', %s, 'EXECUTE'), "
                        "has_function_privilege('public', %s, 'EXECUTE'), "
                        "has_function_privilege('authenticated', %s, 'EXECUTE')", (fn, fn, fn))
            assert cur.fetchone() == (False, False, True)
    pg.rollback()
