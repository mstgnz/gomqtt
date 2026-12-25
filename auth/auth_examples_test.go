package auth_test

import (
	"context"
	"fmt"
	"strings"

	"github.com/mstgnz/gomqtt/v2/auth"
)

func Example() {
	ctx := context.Background()
	service, err := auth.New(strings.Repeat("s", 32), nil)
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := service.CreateUser(ctx, auth.NewUser{Username: "sensor", Password: "long enough"}); err != nil {
		fmt.Println(err)
		return
	}
	permission := auth.Permission{TopicPattern: "devices/{username}/#", AccessLevel: auth.Write}
	if err := service.SetPermission(ctx, "sensor", permission); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(service.AuthorizePublish("sensor", "client-1", "devices/sensor/temperature"))
	fmt.Println(service.AuthorizePublish("sensor", "client-1", "devices/other/temperature"))
	// Output:
	// <nil>
	// permission denied
}
