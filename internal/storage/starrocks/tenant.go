package starrocks

import "context"

type tenantContextKey struct{}

// ContextWithTenant records an already-authenticated tenant identity for
// trusted in-process callers such as the gRPC authentication interceptor.
// Untrusted wire metadata must never be passed through without authentication.
func ContextWithTenant(ctx context.Context, tenant string) context.Context {
	if tenant == "" {
		tenant = DefaultTenant
	}
	return context.WithValue(ctx, tenantContextKey{}, tenant)
}

func tenantFromContext(ctx context.Context) string {
	if tenant, ok := ctx.Value(tenantContextKey{}).(string); ok && tenant != "" {
		return tenant
	}
	return DefaultTenant
}
