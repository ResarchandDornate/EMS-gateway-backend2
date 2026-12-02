"""Command authorization matrix (CG-26) — who may send which command type."""
import pytest

from src.commands.service import COMMAND_TYPES, effective_role, may_send, stamped_role

_OPERATOR_OK = {"pair_zero_power", "pair_safe_stop", "pair_abort", "safe_stop_all", "automation_disable"}


def test_effective_role_prefers_highest():
    assert effective_role({"site_operator", "org_admin"}) == "org_admin"
    assert effective_role({"super_admin", "site_operator"}) == "super_admin"
    assert effective_role({"site_operator"}) == "site_operator"
    assert effective_role(set()) is None


@pytest.mark.parametrize("role", ["super_admin", "org_admin"])
@pytest.mark.parametrize("ctype", sorted(COMMAND_TYPES))
def test_elevated_roles_send_anything(role, ctype):
    assert may_send(role, ctype) is True


@pytest.mark.parametrize("ctype", sorted(COMMAND_TYPES))
def test_operator_held_to_safe_subset(ctype):
    assert may_send("site_operator", ctype) is (ctype in _OPERATOR_OK)


def test_new_kalpa_commands_are_admin_only():
    # pair_next_step (stepwise pairing) and automation_rearm (clear a latched fault) are
    # additive v1.5 types: admins send them, a site_operator never does.
    for ctype in ("pair_next_step", "automation_rearm"):
        assert ctype in COMMAND_TYPES
        assert may_send("super_admin", ctype) is True
        assert may_send("org_admin", ctype) is True
        assert may_send("site_operator", ctype) is False


def test_unknown_type_always_refused():
    for role in ("super_admin", "org_admin", "site_operator"):
        assert may_send(role, "drop_everything") is False


def test_no_command_role_refused():
    assert may_send(None, "safe_stop_all") is False


def test_stamped_role_passthrough_when_unmapped():
    assert stamped_role("org_admin", "gw-a", {}) == "org_admin"
    assert stamped_role("site_operator", "gw-a", {"gw-b": {"org_admin": "admin"}}) == "site_operator"


def test_stamped_role_maps_only_its_own_gateway():
    m = {"gw-kalpa": {"super_admin": "internal_admin", "org_admin": "admin", "site_operator": "admin"}}
    assert stamped_role("org_admin", "gw-kalpa", m) == "admin"
    assert stamped_role("super_admin", "gw-kalpa", m) == "internal_admin"
    assert stamped_role("org_admin", "gw-cleanhedge", m) == "org_admin"
    assert stamped_role("super_admin", "gw-kalpa", {"gw-kalpa": {"org_admin": "admin"}}) == "super_admin"
