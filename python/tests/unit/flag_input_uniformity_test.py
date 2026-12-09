# Copyright 2023-2026 Aerospike, Inc.
#
# Portions may be licensed to Aerospike, Inc. under one or more contributor
# license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

"""Per-surface tests asserting every flag-accepting entry point honors the four
input modes uniformly:

  1. ``int`` bitmask  ............................. e.g. ``5``
  2. single ``Enum``  .............................. e.g. ``ListWriteFlags.ADD_UNIQUE``
  3. ``Enum | Enum``  (returns ``int``)  ........... e.g. ``A | B``
  4. ``int(Enum) | int(Enum)``  .................... explicit cast form

Plus a ``TestBitwiseOperators`` block that exercises every bitwise dunder
(``|``, ``&``, ``^``, ``~``) on every flag enum, covering Enum-Enum,
Enum-int, and int-Enum directions.  This is the runtime contract that the
``IntEnum`` stubs promise.  ``TestOutOfRangeFlags`` pins that an ``int``
that does not fit the one-byte wire field is refused rather than truncated.

Surfaces covered:
  - BitPolicy(...) / .write_flags
  - ListPolicy(...) / .write_flags
  - MapPolicy.flags / MapPolicy.raw_flags (regression for lossy `flags`)
  - HLLPolicy(...) / .write_flags
  - ExpOperation.read / .write (flags kwarg)
  - StringOperation and the FilterExpression string builders (flags,
    write_flags and regex_flags), including the write-flag combinations
    refused before sending
  - CdtOperation / FilterExpression select and modify by path (flag)
"""

import pytest
from aerospike_native import (
    BitPolicy,
    BitWriteFlags,
    CdtOperation,
    CTX,
    ExpOperation,
    ExpReadFlags,
    ExpType,
    ExpWriteFlags,
    FilterExpression as fe,
    HLLPolicy,
    HLLWriteFlags,
    HllOperation,
    ListPolicy,
    ListWriteFlags,
    MapPolicy,
    MapWriteFlags,
    ModifyFlags,
    SelectFlags,
    StringOperation,
    StringRegexFlags,
    StringWriteFlags,
)


def _exp() -> "fe":
    """Build any concrete FilterExpression for ExpOperation.read/write."""
    return fe.int_val(0)


# ---------------------------------------------------------------------------
# BitPolicy
# ---------------------------------------------------------------------------

class TestBitPolicyFlagInputs:

    EXPECTED = BitWriteFlags.CREATE_ONLY | BitWriteFlags.NO_FAIL  # 1 | 4 = 5

    def test_int_bitmask(self):
        bp = BitPolicy(self.EXPECTED)
        assert bp.get_write_flags() == self.EXPECTED

    def test_single_enum(self):
        bp = BitPolicy(BitWriteFlags.CREATE_ONLY)
        assert bp.get_write_flags() == BitWriteFlags.CREATE_ONLY

    def test_enum_or_enum(self):
        bp = BitPolicy(BitWriteFlags.CREATE_ONLY | BitWriteFlags.NO_FAIL)
        assert bp.get_write_flags() == self.EXPECTED

    def test_int_cast_or(self):
        # Explicit int() casts are exercised here on purpose; this is one of
        # the four documented input forms and must keep working.
        bp = BitPolicy(int(BitWriteFlags.CREATE_ONLY) | int(BitWriteFlags.NO_FAIL))
        assert bp.get_write_flags() == self.EXPECTED

    def test_setter_all_modes(self):
        bp = BitPolicy(None)
        bp.set_write_flags(self.EXPECTED)
        assert bp.get_write_flags() == self.EXPECTED
        bp.set_write_flags(BitWriteFlags.UPDATE_ONLY)
        assert bp.get_write_flags() == BitWriteFlags.UPDATE_ONLY
        bp.set_write_flags(BitWriteFlags.CREATE_ONLY | BitWriteFlags.NO_FAIL)
        assert bp.get_write_flags() == self.EXPECTED
        bp.set_write_flags(int(BitWriteFlags.CREATE_ONLY) | int(BitWriteFlags.NO_FAIL))
        assert bp.get_write_flags() == self.EXPECTED


# ---------------------------------------------------------------------------
# ListPolicy
# ---------------------------------------------------------------------------

class TestListPolicyFlagInputs:

    EXPECTED = ListWriteFlags.ADD_UNIQUE | ListWriteFlags.NO_FAIL  # 1 | 4 = 5

    def test_int_bitmask(self):
        lp = ListPolicy(None, self.EXPECTED)
        assert lp.write_flags == self.EXPECTED

    def test_single_enum(self):
        lp = ListPolicy(None, ListWriteFlags.ADD_UNIQUE)
        assert lp.write_flags == ListWriteFlags.ADD_UNIQUE

    def test_enum_or_enum(self):
        lp = ListPolicy(None, ListWriteFlags.ADD_UNIQUE | ListWriteFlags.NO_FAIL)
        assert lp.write_flags == self.EXPECTED

    def test_int_cast_or(self):
        # Explicit int() casts are exercised here on purpose.
        lp = ListPolicy(
            None, int(ListWriteFlags.ADD_UNIQUE) | int(ListWriteFlags.NO_FAIL)
        )
        assert lp.write_flags == self.EXPECTED

    def test_setter_all_modes(self):
        lp = ListPolicy(None, None)
        lp.write_flags = self.EXPECTED
        assert lp.write_flags == self.EXPECTED
        lp.write_flags = ListWriteFlags.ADD_UNIQUE
        assert lp.write_flags == ListWriteFlags.ADD_UNIQUE
        lp.write_flags = ListWriteFlags.ADD_UNIQUE | ListWriteFlags.NO_FAIL
        assert lp.write_flags == self.EXPECTED
        lp.write_flags = int(ListWriteFlags.ADD_UNIQUE) | int(ListWriteFlags.NO_FAIL)
        assert lp.write_flags == self.EXPECTED


# ---------------------------------------------------------------------------
# MapPolicy
# ---------------------------------------------------------------------------

class TestMapPolicyFlagInputs:

    EXPECTED = MapWriteFlags.CREATE_ONLY | MapWriteFlags.NO_FAIL  # 1 | 4 = 5

    def test_int_bitmask(self):
        mp = MapPolicy(None, None, self.EXPECTED, None)
        assert mp.raw_flags == self.EXPECTED

    def test_single_enum(self):
        mp = MapPolicy(None, None, MapWriteFlags.CREATE_ONLY, None)
        assert mp.raw_flags == MapWriteFlags.CREATE_ONLY

    def test_enum_or_enum(self):
        mp = MapPolicy(
            None, None, MapWriteFlags.CREATE_ONLY | MapWriteFlags.NO_FAIL, None
        )
        assert mp.raw_flags == self.EXPECTED

    def test_int_cast_or(self):
        # Explicit int() casts are exercised here on purpose.
        mp = MapPolicy(
            None,
            None,
            int(MapWriteFlags.CREATE_ONLY) | int(MapWriteFlags.NO_FAIL),
            None,
        )
        assert mp.raw_flags == self.EXPECTED

    def test_setter_all_modes(self):
        mp = MapPolicy(None, None)
        mp.flags = self.EXPECTED
        assert mp.raw_flags == self.EXPECTED
        mp.flags = MapWriteFlags.CREATE_ONLY
        assert mp.raw_flags == MapWriteFlags.CREATE_ONLY
        mp.flags = MapWriteFlags.CREATE_ONLY | MapWriteFlags.NO_FAIL
        assert mp.raw_flags == self.EXPECTED
        mp.flags = int(MapWriteFlags.CREATE_ONLY) | int(MapWriteFlags.NO_FAIL)
        assert mp.raw_flags == self.EXPECTED


class TestMapPolicyRawFlagsRegression:
    """The legacy ``flags`` getter clamps non-singular bitmasks to a single
    ``MapWriteFlags`` variant (DEFAULT for unknown values), losing information.
    ``raw_flags`` MUST always return the exact ``int`` bitmask that was stored.
    """

    @pytest.mark.parametrize(
        "raw,expected_lossy_default",
        [
            (0, MapWriteFlags.DEFAULT),
            (1, MapWriteFlags.CREATE_ONLY),
            (2, MapWriteFlags.UPDATE_ONLY),
            (4, MapWriteFlags.NO_FAIL),
            (8, MapWriteFlags.PARTIAL),
        ],
    )
    def test_singular_flags_match_legacy_getter(self, raw, expected_lossy_default):
        mp = MapPolicy(None, None, raw, None)
        assert mp.raw_flags == raw
        assert mp.flags == expected_lossy_default

    @pytest.mark.parametrize(
        "raw",
        [
            MapWriteFlags.CREATE_ONLY | MapWriteFlags.NO_FAIL,  # 5
            MapWriteFlags.UPDATE_ONLY | MapWriteFlags.PARTIAL,  # 10
            MapWriteFlags.CREATE_ONLY | MapWriteFlags.PARTIAL,  # 9
            MapWriteFlags.NO_FAIL | MapWriteFlags.PARTIAL,      # 12
            0x0F,
        ],
    )
    def test_raw_flags_preserves_combined_bitmasks(self, raw):
        """raw_flags must round-trip ANY u8 bitmask losslessly."""
        mp = MapPolicy(None, None, raw, None)
        assert mp.raw_flags == raw, (
            f"raw_flags lost information: stored {raw}, got {mp.raw_flags}"
        )

    def test_raw_flags_via_setter_round_trips(self):
        mp = MapPolicy(None, None)
        for raw in (0, 1, 2, 4, 5, 8, 9, 10, 12, 15):
            mp.flags = raw
            assert mp.raw_flags == raw


# ---------------------------------------------------------------------------
# HLLPolicy
# ---------------------------------------------------------------------------

class TestHLLPolicyFlagInputs:

    EXPECTED = HLLWriteFlags.CREATE_ONLY | HLLWriteFlags.NO_FAIL  # 1 | 4 = 5

    def test_int_bitmask(self):
        hp = HLLPolicy(self.EXPECTED)
        assert hp.write_flags == self.EXPECTED

    def test_single_enum(self):
        hp = HLLPolicy(HLLWriteFlags.CREATE_ONLY)
        assert hp.write_flags == HLLWriteFlags.CREATE_ONLY

    def test_enum_or_enum(self):
        hp = HLLPolicy(HLLWriteFlags.CREATE_ONLY | HLLWriteFlags.NO_FAIL)
        assert hp.write_flags == self.EXPECTED

    def test_int_cast_or(self):
        # Explicit int() casts are exercised here on purpose.
        hp = HLLPolicy(int(HLLWriteFlags.CREATE_ONLY) | int(HLLWriteFlags.NO_FAIL))
        assert hp.write_flags == self.EXPECTED

    def test_setter_all_modes(self):
        hp = HLLPolicy()
        hp.write_flags = self.EXPECTED
        assert hp.write_flags == self.EXPECTED
        hp.write_flags = HLLWriteFlags.CREATE_ONLY
        assert hp.write_flags == HLLWriteFlags.CREATE_ONLY
        hp.write_flags = HLLWriteFlags.CREATE_ONLY | HLLWriteFlags.NO_FAIL
        assert hp.write_flags == self.EXPECTED
        hp.write_flags = int(HLLWriteFlags.CREATE_ONLY) | int(HLLWriteFlags.NO_FAIL)
        assert hp.write_flags == self.EXPECTED


# ---------------------------------------------------------------------------
# ExpOperation.read / .write
# ---------------------------------------------------------------------------

class TestExpOperationFlagInputs:
    """ExpOperation.read/write should accept all four input modes for `flags`.

    There is no public getter for the resolved flag value; we just assert the
    constructor doesn't raise and produces an ExpOperation instance for every
    accepted form.
    """

    # ExpReadFlags only defines DEFAULT (0) and EVAL_NO_FAIL (16); we exercise
    # the OR path by combining EVAL_NO_FAIL with DEFAULT (still 16) plus a raw
    # bitmask that includes a bit not enumerated by the Rust enum.
    READ_EXPECTED = ExpReadFlags.EVAL_NO_FAIL  # 16
    WRITE_EXPECTED = ExpWriteFlags.CREATE_ONLY | ExpWriteFlags.POLICY_NO_FAIL  # 1|8=9

    def test_read_int_bitmask(self):
        op = ExpOperation.read("b", _exp(), flags=self.READ_EXPECTED)
        assert op is not None

    def test_read_single_enum(self):
        op = ExpOperation.read("b", _exp(), flags=ExpReadFlags.EVAL_NO_FAIL)
        assert op is not None

    def test_read_enum_or_enum(self):
        op = ExpOperation.read(
            "b", _exp(), flags=ExpReadFlags.DEFAULT | ExpReadFlags.EVAL_NO_FAIL
        )
        assert op is not None

    def test_read_int_cast_or(self):
        op = ExpOperation.read(
            "b",
            _exp(),
            flags=int(ExpReadFlags.DEFAULT) | int(ExpReadFlags.EVAL_NO_FAIL),
        )
        assert op is not None

    def test_read_no_flags(self):
        assert ExpOperation.read("b", _exp()) is not None

    def test_write_int_bitmask(self):
        op = ExpOperation.write("b", _exp(), flags=self.WRITE_EXPECTED)
        assert op is not None

    def test_write_single_enum(self):
        op = ExpOperation.write("b", _exp(), flags=ExpWriteFlags.CREATE_ONLY)
        assert op is not None

    def test_write_enum_or_enum(self):
        op = ExpOperation.write(
            "b", _exp(), flags=ExpWriteFlags.CREATE_ONLY | ExpWriteFlags.POLICY_NO_FAIL
        )
        assert op is not None

    def test_write_int_cast_or(self):
        op = ExpOperation.write(
            "b",
            _exp(),
            flags=int(ExpWriteFlags.CREATE_ONLY) | int(ExpWriteFlags.POLICY_NO_FAIL),
        )
        assert op is not None

    def test_write_no_flags(self):
        assert ExpOperation.write("b", _exp()) is not None


# ---------------------------------------------------------------------------
# StringOperation / FilterExpression string builders
# ---------------------------------------------------------------------------

class TestStringOpFlagInputs:
    """Every string op accepts all four input modes for its write and regex
    flags. No getter exposes the packed flags, so each form only has to build.
    """

    @pytest.mark.parametrize(
        "flags",
        [
            6,  # UPDATE_ONLY | NO_FAIL
            StringWriteFlags.NO_FAIL,
            StringWriteFlags.UPDATE_ONLY | StringWriteFlags.NO_FAIL,
            int(StringWriteFlags.UPDATE_ONLY) | int(StringWriteFlags.NO_FAIL),
        ],
        ids=["int", "enum", "enum_or_enum", "int_cast_or"],
    )
    @pytest.mark.parametrize(
        "build",
        [
            lambda f: StringOperation.append("s", "x", flags=f),
            lambda f: StringOperation.regex_replace("s", "a", "b", write_flags=f),
            lambda f: fe.string_append(f, fe.string_val("x"), fe.string_bin("s")),
        ],
        ids=["op_append", "op_regex_replace", "exp_append"],
    )
    def test_write_flags(self, build, flags):
        assert build(flags) is not None

    @pytest.mark.parametrize(
        "flags",
        [
            17,  # CASE_INSENSITIVE | GLOBAL
            StringRegexFlags.GLOBAL,
            StringRegexFlags.CASE_INSENSITIVE | StringRegexFlags.GLOBAL,
            int(StringRegexFlags.CASE_INSENSITIVE) | int(StringRegexFlags.GLOBAL),
        ],
        ids=["int", "enum", "enum_or_enum", "int_cast_or"],
    )
    @pytest.mark.parametrize(
        "build",
        [
            lambda f: StringOperation.regex_compare("s", "a", f),
            lambda f: StringOperation.regex_replace("s", "a", "b", f),
            lambda f: fe.string_regex_compare_with_flags(fe.string_val("a"), f, fe.string_bin("s")),
            lambda f: fe.string_regex_replace(fe.string_val("a"), fe.string_val("b"), f, fe.string_bin("s")),
        ],
        ids=["op_regex_compare", "op_regex_replace", "exp_regex_compare", "exp_regex_replace"],
    )
    def test_regex_flags(self, build, flags):
        assert build(flags) is not None

    def test_flags_default_to_none_set(self):
        assert StringOperation.append("s", "x") is not None
        assert StringOperation.regex_compare("s", "a") is not None


class TestStringWriteFlagRules:
    """Write flags the server would reject with a parameter error are refused
    when the op or expression is built.
    """

    CREATE_ONLY = StringWriteFlags.CREATE_ONLY

    @pytest.mark.parametrize(
        "build",
        [
            lambda f: StringOperation.insert("s", 0, "x", flags=f),
            lambda f: fe.string_insert(f, fe.int_val(0), fe.string_val("x"), fe.string_bin("s")),
        ],
        ids=["op", "exp"],
    )
    def test_undefined_bit_is_refused(self, build):
        with pytest.raises(ValueError, match="invalid string write flags 8"):
            build(8)

    @pytest.mark.parametrize(
        "build",
        [
            lambda f: StringOperation.insert("s", 0, "x", flags=f),
            lambda f: fe.string_insert(f, fe.int_val(0), fe.string_val("x"), fe.string_bin("s")),
        ],
        ids=["op", "exp"],
    )
    def test_create_only_with_update_only_is_refused(self, build):
        with pytest.raises(ValueError, match="mutually exclusive"):
            build(self.CREATE_ONLY | StringWriteFlags.UPDATE_ONLY)

    @pytest.mark.parametrize(
        "build",
        [
            lambda f: StringOperation.upper("s", flags=f),
            lambda f: StringOperation.snip("s", 0, 1, flags=f),
            lambda f: StringOperation.regex_replace("s", "a", "b", write_flags=f),
            lambda f: fe.string_upper(f, fe.string_bin("s")),
            lambda f: fe.string_replace(f, fe.string_val("a"), fe.string_val("b"), fe.string_bin("s")),
        ],
        ids=["op_upper", "op_snip", "op_regex_replace", "exp_upper", "exp_replace"],
    )
    def test_create_only_on_an_op_that_cannot_create_is_refused(self, build):
        with pytest.raises(ValueError, match="cannot create a bin"):
            build(self.CREATE_ONLY)

    def test_create_only_with_a_ctx_path_is_refused(self):
        with pytest.raises(ValueError, match="CTX path"):
            StringOperation.append("lst", "x", flags=self.CREATE_ONLY, ctx=[CTX.list_index(0)])

    def test_valid_combinations_build(self):
        assert StringOperation.append("s", "x", flags=self.CREATE_ONLY | StringWriteFlags.NO_FAIL)
        assert StringOperation.append("s", "x", flags=self.CREATE_ONLY, ctx=[])
        assert StringOperation.upper("s", flags=StringWriteFlags.UPDATE_ONLY, ctx=[CTX.list_index(0)])
        assert fe.string_pad_start(self.CREATE_ONLY, fe.int_val(4), fe.string_val("0"), fe.string_bin("s"))


# ---------------------------------------------------------------------------
# CDT path select / modify flags
# ---------------------------------------------------------------------------

class TestPathFlags:
    """A negative path flag, or one carrying the internal apply bit, is refused
    by the select and modify builders alike.
    """

    @pytest.mark.parametrize("flag", [-1, 4, SelectFlags.VALUE | 4])
    @pytest.mark.parametrize(
        "build",
        [
            lambda f: CdtOperation.select_by_path("m", f, [CTX.all_children()]),
            lambda f: CdtOperation.modify_by_path("m", f, fe.int_val(1), [CTX.all_children()]),
            lambda f: fe.exp_select_by_path(ExpType.LIST, f, fe.map_bin("m"), [CTX.all_children()]),
            lambda f: fe.exp_modify_by_path(
                ExpType.MAP, f, fe.map_bin("m"), fe.int_val(1), [CTX.all_children()]),
        ],
        ids=["op_select", "op_modify", "exp_select", "exp_modify"],
    )
    def test_refused(self, build, flag):
        with pytest.raises(ValueError, match=f"flag {flag}"):
            build(flag)

    def test_defined_flags_build(self):
        ctx = [CTX.all_children()]
        assert CdtOperation.select_by_path("m", SelectFlags.MAP_KEY_VALUE | SelectFlags.NO_FAIL, ctx)
        assert CdtOperation.modify_by_path("m", ModifyFlags.NO_FAIL, fe.int_val(1), ctx)


# ---------------------------------------------------------------------------
# Bitwise operators on flag enums (the IntEnum stub contract)
# ---------------------------------------------------------------------------

class TestBitwiseOperators:
    """All flag enums must support |, &, ^, ~ in every direction at runtime,
    matching what the ``IntEnum`` stubs promise to type-checkers.
    """

    @pytest.mark.parametrize(
        "a,b,a_val,b_val",
        [
            (ListWriteFlags.ADD_UNIQUE, ListWriteFlags.NO_FAIL, 1, 4),
            (MapWriteFlags.CREATE_ONLY, MapWriteFlags.NO_FAIL, 1, 4),
            (BitWriteFlags.CREATE_ONLY, BitWriteFlags.NO_FAIL, 1, 4),
            (HLLWriteFlags.CREATE_ONLY, HLLWriteFlags.NO_FAIL, 1, 4),
            (ExpWriteFlags.CREATE_ONLY, ExpWriteFlags.POLICY_NO_FAIL, 1, 8),
            (ExpReadFlags.DEFAULT, ExpReadFlags.EVAL_NO_FAIL, 0, 16),
            (StringWriteFlags.CREATE_ONLY, StringWriteFlags.NO_FAIL, 1, 4),
            (StringRegexFlags.CASE_INSENSITIVE, StringRegexFlags.GLOBAL, 1, 16),
        ],
    )
    def test_or_and_xor_invert_enum_enum(self, a, b, a_val, b_val):
        assert (a | b) == (a_val | b_val)
        assert (a & b) == (a_val & b_val)
        assert (a ^ b) == (a_val ^ b_val)

    @pytest.mark.parametrize(
        "flag,val,bit",
        [
            (ListWriteFlags.ADD_UNIQUE, 1, 0xFF),
            (MapWriteFlags.CREATE_ONLY, 1, 0xFF),
            (BitWriteFlags.CREATE_ONLY, 1, 0xFF),
            (HLLWriteFlags.CREATE_ONLY, 1, 0xFF),
            (ExpWriteFlags.CREATE_ONLY, 1, 0xFF),
            (ExpReadFlags.EVAL_NO_FAIL, 16, 0xFF),
            (StringWriteFlags.CREATE_ONLY, 1, 0xFF),
            (StringRegexFlags.GLOBAL, 16, 0xFF),
        ],
    )
    def test_enum_int_bidirectional(self, flag, val, bit):
        assert (flag | bit) == (val | bit)
        assert (bit | flag) == (val | bit)
        assert (flag & bit) == (val & bit)
        assert (bit & flag) == (val & bit)
        assert (flag ^ bit) == (val ^ bit)
        assert (bit ^ flag) == (val ^ bit)

    @pytest.mark.parametrize(
        "flag,val",
        [
            (ListWriteFlags.ADD_UNIQUE, 1),
            (MapWriteFlags.CREATE_ONLY, 1),
            (BitWriteFlags.CREATE_ONLY, 1),
            (HLLWriteFlags.CREATE_ONLY, 1),
            (ExpWriteFlags.CREATE_ONLY, 1),
            (ExpReadFlags.EVAL_NO_FAIL, 16),
            (StringWriteFlags.CREATE_ONLY, 1),
            (StringRegexFlags.GLOBAL, 16),
        ],
    )
    def test_invert_returns_masked_complement(self, flag, val):
        # Flag enums use u8-masked complement so ~A is positive and bit-ready.
        assert (~flag) == (~val) & 0xFF
        assert ((~flag) & 0xFF) == ((~val) & 0xFF)


# ---------------------------------------------------------------------------
# Out-of-range int bitmasks
# ---------------------------------------------------------------------------

class TestOutOfRangeFlags:
    """Write flags travel as one byte. Truncating a wider ``int`` would send
    a different flag set (256 becomes DEFAULT, -1 every flag at once), so
    every entry point refuses it instead.
    """

    @pytest.mark.parametrize("raw", [256, -1])
    @pytest.mark.parametrize(
        "build",
        [
            lambda f: BitPolicy(f),
            lambda f: ListPolicy(None, f),
            lambda f: MapPolicy(None, None, f, None),
            lambda f: HLLPolicy(f),
            lambda f: HllOperation.init("hll", 8, flags=f),
            lambda f: HllOperation.add("hll", ["a"], 8, flags=f),
            lambda f: HllOperation.set_union("hll", [], flags=f),
            lambda f: StringOperation.append("s", "x", flags=f),
            lambda f: StringOperation.regex_compare("s", "a", f),
            lambda f: StringOperation.regex_replace("s", "a", "b", write_flags=f),
            lambda f: fe.string_append(f, fe.string_val("x"), fe.string_bin("s")),
            lambda f: fe.string_regex_compare_with_flags(fe.string_val("a"), f, fe.string_bin("s")),
            lambda f: StringWriteFlags.NO_FAIL | f,
            lambda f: StringRegexFlags.GLOBAL | f,
        ],
        ids=[
            "bit", "list", "map", "hll", "hll_init", "hll_add", "hll_set_union",
            "string_append", "string_regex_compare", "string_regex_replace",
            "exp_string_append", "exp_string_regex_compare",
            "string_write_flags_or", "string_regex_flags_or",
        ],
    )
    def test_constructor_rejects(self, build, raw):
        with pytest.raises(ValueError, match="0-255"):
            build(raw)

    def test_setters_reject_and_keep_the_old_flags(self):
        hp = HLLPolicy(HLLWriteFlags.CREATE_ONLY)
        with pytest.raises(ValueError, match="0-255"):
            hp.write_flags = 256
        assert hp.write_flags == HLLWriteFlags.CREATE_ONLY

        mp = MapPolicy(None, None)
        with pytest.raises(ValueError, match="0-255"):
            mp.flags = -1
        assert mp.raw_flags == 0

    def test_full_byte_is_accepted(self):
        assert HLLPolicy(255).write_flags == 255
        assert ListPolicy(None, 255).write_flags == 255

    def test_wider_int_does_not_alias_a_flag(self):
        # 257 truncated to a byte is 1, which used to compare equal.
        assert ListWriteFlags.ADD_UNIQUE != 257
        assert HLLWriteFlags.CREATE_ONLY != 257
        assert StringWriteFlags.CREATE_ONLY != 257
        assert StringRegexFlags.CASE_INSENSITIVE != 257
