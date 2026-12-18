package operator

// ValidGuardBearerToken is the byte-level credential format accepted by the
// managed host bearer auth. It validates format, not cryptographic entropy.
func ValidGuardBearerToken(token string) bool {
	if len(token) == 0 || len(token) > 4096 {
		return false
	}
	for i := 0; i < len(token); i++ {
		if token[i] < 0x21 || token[i] > 0x7e {
			return false
		}
	}
	return true
}
