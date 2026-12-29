package elastic

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
)

var ErrNoComputors = errors.New("no computor list found")

type ComputorsClient struct {
	*Client
	computorsIndex string
}

// WithComputors adds access to the computor lists.
func (c *Client) WithComputors(computorsIndex string) *ComputorsClient {
	return &ComputorsClient{Client: c, computorsIndex: computorsIndex}
}

// GetFirstTickOfEpoch returns the tick number of the first computor list, which is the initial tick of the epoch.
func (c *ComputorsClient) GetFirstTickOfEpoch(ctx context.Context, epoch uint32) (uint32, error) {
	query := `{ "size": 1, "query": { "term": { "epoch": %d } }, "sort": [ { "tickNumber": { "order": "asc" } } ] }`

	res, err := c.esClient.Search(
		c.esClient.Search.WithContext(ctx),
		c.esClient.Search.WithIndex(c.computorsIndex),
		c.esClient.Search.WithSource("epoch", "tickNumber"),
		c.esClient.Search.WithAllowPartialSearchResults(false),
		c.esClient.Search.WithBody(strings.NewReader(fmt.Sprintf(query, epoch))),
	)
	if err != nil {
		return 0, fmt.Errorf("calling elastic: %w", err)
	}
	defer func(Body io.ReadCloser) {
		err := Body.Close()
		if err != nil {
			log.Printf("Error closing body: %v", err)
		}
	}(res.Body)
	if res.IsError() {
		return 0, fmt.Errorf("got error response from elastic: %s", res.String())
	}

	var response elasticHits
	if err = json.NewDecoder(res.Body).Decode(&response); err != nil {
		return 0, fmt.Errorf("decoding response: %w", err)
	}
	if len(response.Hits.Hits) == 0 {
		return 0, fmt.Errorf("epoch [%d]: %w", epoch, ErrNoComputors)
	}
	var computors struct {
		TickNumber uint32 `json:"tickNumber"`
	}
	if err = json.Unmarshal(response.Hits.Hits[0].Source, &computors); err != nil {
		return 0, fmt.Errorf("unmarshalling hit.source: %w", err)
	}
	return computors.TickNumber, nil
}
