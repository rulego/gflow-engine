package service

// newTestIdentity 返回包内测试身份替身（带种子夹具）。
// 包内测试直接使用它：service/identitytest 公开包会反向 import service，
// 包内测试不能 import 它（import cycle）。
func newTestIdentity() *mockIdentityService {
	return newMockIdentityService()
}
