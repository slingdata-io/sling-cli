package iop

import (
	"strings"
	"testing"

	"github.com/spf13/cast"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestXMLDecoderTextValuesStayStrings(t *testing.T) {
	xmlData := `<root><row><name>Nan</name><code>Inf</code><label>Infinity</label><grade>F</grade><flag>t</flag><price>1.5</price><ok>true</ok><off>false</off></row></root>`
	xd := NewXMLDecoder(strings.NewReader(xmlData))

	var obj interface{}
	if err := xd.Decode(&obj); err != nil {
		t.Fatal(err)
	}
	rec := obj.(map[string]interface{})

	for _, k := range []string{"name", "code", "label", "grade", "flag"} {
		if _, ok := rec[k].(string); !ok {
			t.Errorf("%s: expected string, got %T (%v)", k, rec[k], rec[k])
		}
	}
	if rec["name"] != "Nan" || rec["code"] != "Inf" || rec["label"] != "Infinity" {
		t.Errorf("text values were altered: %v", rec)
	}
	if f, ok := rec["price"].(float64); !ok || f != 1.5 {
		t.Errorf("price: expected float64 1.5, got %T (%v)", rec["price"], rec["price"])
	}
	if b, ok := rec["ok"].(bool); !ok || !b {
		t.Errorf("ok: expected bool true, got %T (%v)", rec["ok"], rec["ok"])
	}
	if b, ok := rec["off"].(bool); !ok || b {
		t.Errorf("off: expected bool false, got %T (%v)", rec["off"], rec["off"])
	}
}

func TestXMLDecoderZeroPrefixAndLargeIntsStayStrings(t *testing.T) {
	xmlData := `<root><row><zip>02134</zip><code>007</code><id>12345678901234567891</id><frac>0.5</frac><zero>0</zero><qty>42</qty></row></root>`
	xd := NewXMLDecoder(strings.NewReader(xmlData))

	var obj interface{}
	if err := xd.Decode(&obj); err != nil {
		t.Fatal(err)
	}
	rec := obj.(map[string]interface{})

	for k, want := range map[string]string{"zip": "02134", "code": "007", "id": "12345678901234567891"} {
		if got, ok := rec[k].(string); !ok || got != want {
			t.Errorf("%s: expected string %q, got %T (%v)", k, want, rec[k], rec[k])
		}
	}
	for k, want := range map[string]float64{"frac": 0.5, "zero": 0, "qty": 42} {
		if got, ok := rec[k].(float64); !ok || got != want {
			t.Errorf("%s: expected float64 %v, got %T (%v)", k, want, rec[k], rec[k])
		}
	}
}

func TestXMLDecoderParseValue(t *testing.T) {
	cases := map[string]any{
		"02134": "02134", "007": "007", "00.5": "00.5",
		"-007": -7.0, "+007": 7.0, // signed values are numbers, as in CSV
		"0e5": "0e5", "0x1Fp0": "0x1Fp0", // hasZeroPrefix keeps these as text too
		"0": 0.0, "-0": 0.0, "+0": 0.0, "0.5": 0.5, "-0.5": -0.5, "0.": 0.0, "42": 42.0, "+5": 5.0,
		"9007199254740992": 9007199254740992.0, "-9007199254740992": -9007199254740992.0, // ±2^53 is exact
		"9007199254740993": int64(9007199254740993), "-9007199254740993": int64(-9007199254740993),
		"1152921504606846977": int64(1152921504606846977),
		"9223372036854775808": "9223372036854775808", "123456789012345678901234": "123456789012345678901234",
		"1.5e300": 1.5e300, "abc": "abc", "true": true, "t": "t",
	}
	xd := &xmlDecoder{}
	for text, want := range cases {
		assert.Equal(t, want, xd.parseValue(text), text)
		if hasZeroPrefix(text) {
			assert.Equal(t, text, xd.parseValue(text), "must agree with hasZeroPrefix: %s", text)
		}
	}

	// jmespath/jq mode: big integers stay float64 as before, codes stay text
	xd.floatInts = true
	assert.Equal(t, float64(1152921504606846977), xd.parseValue("1152921504606846977"))
	assert.Equal(t, 1.2345678901234568e+23, xd.parseValue("123456789012345678901234"))
	assert.Equal(t, "02134", xd.parseValue("02134"))
}

func TestXMLZeroPrefixStreamTypes(t *testing.T) {
	xmlData := `<root>
<row><zip> 02134 </zip><id>1152921504606846977</id><big>123456789012345678901234</big><qty>42</qty></row>
<row><zip>12345</zip><id>7</id><big>8</big><qty>1.5</qty></row>
</root>`
	ds := NewDatastream(nil)
	require.NoError(t, ds.ConsumeXmlReader(strings.NewReader(xmlData)))
	data, err := ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, data.Rows, 2)

	col := func(name string) (ColumnType, []string) {
		c := data.Columns.GetColumn(name)
		require.NotNil(t, c, name)
		return c.Type, []string{cast.ToString(data.Rows[0][c.Position-1]), cast.ToString(data.Rows[1][c.Position-1])}
	}

	typ, vals := col("zip")
	assert.Equal(t, StringType, typ)
	assert.Equal(t, []string{"02134", "12345"}, vals)

	typ, vals = col("id")
	assert.Equal(t, BigIntType, typ)
	assert.Equal(t, []string{"1152921504606846977", "7"}, vals)

	typ, vals = col("big")
	assert.Equal(t, DecimalType, typ)
	assert.Equal(t, []string{"123456789012345678901234", "8"}, vals)

	typ, vals = col("qty")
	assert.Equal(t, DecimalType, typ)
	assert.Equal(t, []string{"42", "1.5"}, vals)

	// jq compares big integers as numbers (int64 input would not match)
	ds = NewDatastream(nil)
	ds.Sp.Config.Jq = `select(.id > 100)`
	require.NoError(t, ds.ConsumeXmlReader(strings.NewReader(xmlData)))
	data, err = ds.Collect(0)
	require.NoError(t, err)
	require.Len(t, data.Rows, 1)
	c := data.Columns.GetColumn("zip")
	require.NotNil(t, c)
	assert.Equal(t, StringType, c.Type)
	assert.Equal(t, "02134", cast.ToString(data.Rows[0][c.Position-1]))
}
