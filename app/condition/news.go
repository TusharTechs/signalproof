package condition

import (
	"encoding/json"
	"fmt"
	"strings"
)

// News watches a symbol's news feed: the rule fires once for every fresh item.
// It is a whole condition: a news item is an event, not a level that can be
// combined with price comparisons.
type News struct {
	Contains string `json:"contains,omitempty"` // optional case-insensitive filter on the title
}

// Matches reports whether a news title passes the filter.
func (n *News) Matches(title string) bool {
	return n.Contains == "" || strings.Contains(strings.ToLower(title), strings.ToLower(n.Contains))
}

func parseNews(body json.RawMessage, obj map[string]json.RawMessage, path string, depth int) (*Node, error) {
	if depth > 0 {
		return nil, fmt.Errorf(`%s: "news" must be the whole condition, e.g. {"news": {}}; it cannot be nested in all/any`, path)
	}
	if len(obj) != 1 {
		return nil, fmt.Errorf(`%s: "news" must be the only key, e.g. {"news": {"contains": "earnings"}}`, path)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil || raw == nil {
		return nil, fmt.Errorf(`%s.news: must be an object, e.g. {"news": {}} or {"news": {"contains": "earnings"}}`, path)
	}
	n := &News{}
	for k, v := range raw {
		if k != "contains" {
			return nil, fmt.Errorf(`%s.news: unknown key %q, only "contains" is supported`, path, k)
		}
		if err := json.Unmarshal(v, &n.Contains); err != nil {
			return nil, fmt.Errorf(`%s.news.contains: must be a string`, path)
		}
	}
	return &Node{News: n}, nil
}
