// Official Go client (gRPC). usage: go run . <host> <grpc port> [api key]
package main

import (
	"context"
	"fmt"
	"os"
	"strconv"

	"github.com/qdrant/go-client/qdrant"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func check(ok bool, what string) {
	if !ok {
		panic("wrong result: " + what)
	}
}

func main() {
	ctx := context.Background()
	key := ""
	if len(os.Args) > 3 {
		key = os.Args[3]
	}
	c := must(qdrant.NewClient(&qdrant.Config{Host: os.Args[1], Port: must(strconv.Atoi(os.Args[2])), APIKey: key}))
	const name = "go_client"
	if must(c.CollectionExists(ctx, name)) {
		c.DeleteCollection(ctx, name)
	}
	if err := c.CreateCollection(ctx, &qdrant.CreateCollection{CollectionName: name,
		VectorsConfig: qdrant.NewVectorsConfig(&qdrant.VectorParams{Size: 3, Distance: qdrant.Distance_Cosine})}); err != nil {
		panic(err)
	}
	wait := true
	points := []*qdrant.PointStruct{}
	for i := 1; i <= 20; i++ {
		points = append(points, &qdrant.PointStruct{Id: qdrant.NewIDNum(uint64(i)), Vectors: qdrant.NewVectors(float32(i), 1, 0),
			Payload: qdrant.NewValueMap(map[string]any{"n": i, "even": i%2 == 0, "tags": []any{"a", "b"}})})
	}
	r := must(c.Upsert(ctx, &qdrant.UpsertPoints{CollectionName: name, Wait: &wait, Points: points}))
	check(r.GetStatus() == qdrant.UpdateStatus_Completed, "status")
	limit := uint64(3)
	hits := must(c.Query(ctx, &qdrant.QueryPoints{CollectionName: name, Query: qdrant.NewQuery(20, 1, 0), Limit: &limit,
		Filter:      &qdrant.Filter{Must: []*qdrant.Condition{qdrant.NewMatchBool("even", true)}},
		WithPayload: qdrant.NewWithPayload(true), WithVectors: qdrant.NewWithVectors(true)}))
	check(len(hits) == 3 && hits[0].GetId().GetNum() == 20 && hits[1].GetId().GetNum() == 18, "query")
	check(hits[0].GetPayload()["n"].GetIntegerValue() == 20, "payload")
	check(len(hits[0].GetVectors().GetVector().GetDense().GetData()) == 3, "vector")
	check(must(c.Count(ctx, &qdrant.CountPoints{CollectionName: name})) == 20, "count")
	_, err := c.Query(ctx, &qdrant.QueryPoints{CollectionName: "missing", Query: qdrant.NewQuery(1, 2, 3)})
	check(err != nil, "error for a missing collection")
	c.DeleteCollection(ctx, name)
	fmt.Println("go client ok")
}
