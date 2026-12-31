// Added only to the second executable in the rolling deployment test.
package main

import "fmt"

func init() {
	fmt.Println("RHIZA_ROLLING_FIXTURE_REVISION=2")
}
