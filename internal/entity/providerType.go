package entity

type ProviderType int

const (
	ProviderTypeInvalid ProviderType = iota
	ProviderTypeEmail
)

func (p ProviderType) String() string {
	switch p {
	case 1:
		return "email"
	default:
		return "invalid provider"
	}
}

func providerTypeFromString(s string) ProviderType {
	switch s {
	case "email":
		return ProviderTypeEmail
	default:
		return ProviderTypeInvalid
	}
}
