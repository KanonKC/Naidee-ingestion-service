package claude

import (
	"reflect"
	"testing"
)

func TestDecodeFoodShops(t *testing.T) {
	shops, err := decodeFoodShops("```json\n" + `{"shops":[
		{"name":" Guss Damn Good ","name_th":"","branch":"อารีย์ 1","place_queries":["ซอยอารีย์ 1","a","b","c"],"in_bangkok":true,"categories":["Dessert","sushi"],"price_min":120,"price_max":90},
		{"name":" ","branch":"x"}
	]}` + "\n```")
	if err != nil || len(shops) != 1 {
		t.Fatalf("%v %+v", err, shops)
	}
	shop := shops[0]
	if shop.Name != "Guss Damn Good" || shop.NameTH != nil || *shop.PriceMin != 90 || *shop.PriceMax != 120 {
		t.Fatalf("%+v", shop)
	}
	if !reflect.DeepEqual(shop.Categories, []string{"dessert"}) || !reflect.DeepEqual(shop.PlaceQueries, []string{"ซอยอารีย์ 1", "a", "b"}) {
		t.Fatalf("%+v", shop)
	}

	if shops, err := decodeFoodShops(`{"shops":[]}`); err != nil || len(shops) != 0 {
		t.Fatalf("an empty list is an answer: %v %v", shops, err)
	}
	for _, bad := range []string{"", "ไม่มีร้าน", `{}`, `{"is_event":false}`, `{"shops":[{"name":"cut o`} {
		if _, err := decodeFoodShops(bad); err == nil {
			t.Fatalf("%q must fail, so the post is tried again", bad)
		}
	}
}
