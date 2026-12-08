package classify

import (
	"net/http"
	"reflect"
	"testing"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestClassifyStrongFeaturesAndNaturalize(t *testing.T) {
	body := []byte(`{
		"model": "claude-sonnet-4-5",
		"temperature": 0.4,
		"top_p": 0.9,
		"max_tokens": 1024,
		"stop": ["DONE", "\nHuman:"],
		"n": 2,
		"tools": [{"type": "web_search_20250305", "name": "web_search"}]
	}`)
	res := Classify(body, http.Header{}, false)
	if !res.RequiresL0Only {
		t.Fatalf("expected requires_l0_only=true")
	}
	if !reflect.DeepEqual(res.L0OnlyReasons, []string{"param:n>1"}) {
		t.Fatalf("expected only param:n>1 reason, got %+v", res.L0OnlyReasons)
	}
	wantStops := []string{"DONE", "\nHuman:"}
	if !reflect.DeepEqual(res.StopSequences, wantStops) {
		t.Fatalf("expected stops %v, got %v", wantStops, res.StopSequences)
	}
	if res.IgnoredParamsHeaderValue() != "temperature,top_p,max_tokens,stop,tool:web_search_20250305" {
		t.Fatalf("unexpected ignored header: %s", res.IgnoredParamsHeaderValue())
	}
	if res.DegradationPolicy != edgepb.PolicyNaturalize {
		t.Fatalf("expected NATURALIZE policy, got %s", res.DegradationPolicy)
	}
}

func TestClassifyStrictAndForcedToolChoice(t *testing.T) {
	headers := http.Header{}
	headers.Set(HeaderStrict, "true")
	res := Classify([]byte(`{"model":"gpt-6.2-sol","tool_choice":{"type":"tool","name":"bash"}}`), headers, false)
	if !res.RequiresL0Only || res.DegradationPolicy != edgepb.PolicyStrict {
		t.Fatalf("expected L0 strict mode, got %+v", res)
	}

	titleRes := Classify([]byte(`{"model":"gpt-5.3-codex","messages":[{"role":"user","content":"Generate a short title for: hello world"}]}`), nil, false)
	if titleRes.RequiresL0Only || !titleRes.ShortTitleLikeRequest {
		t.Fatalf("expected shortTitleLikeRequest=true without L0 lock, got %+v", titleRes)
	}
}

func TestClassifyBuiltinToolDegradesUnlessStrict(t *testing.T) {
	body := []byte(`{"model":"gpt-5.3-codex","tools":[{"type":"function","name":"shell","parameters":{"type":"object","properties":{}}},{"type":"web_search"}]}`)

	natRes := Classify(body, http.Header{}, false)
	if natRes.RequiresL0Only {
		t.Fatalf("expected requires_l0_only=false in NATURALIZE mode, got reasons=%+v", natRes.L0OnlyReasons)
	}
	if natRes.IgnoredParamsHeaderValue() != "tool:web_search" {
		t.Fatalf("expected ignored header tool:web_search, got %q", natRes.IgnoredParamsHeaderValue())
	}

	strictHeaders := http.Header{}
	strictHeaders.Set(HeaderStrict, "true")
	strictRes := Classify(body, strictHeaders, false)
	if !strictRes.RequiresL0Only {
		t.Fatalf("expected requires_l0_only=true in strict mode")
	}
	foundToolReason := false
	for _, r := range strictRes.L0OnlyReasons {
		if r == "tool:web_search" {
			foundToolReason = true
			break
		}
	}
	if !foundToolReason {
		t.Fatalf("expected L0OnlyReasons to contain tool:web_search, got %+v", strictRes.L0OnlyReasons)
	}
}
