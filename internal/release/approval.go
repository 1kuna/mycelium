package release

import (
	"os"

	"mycelium/internal/myce"
)

// ReadApproval verifies a local manifest and constructs the public approval request.
func ReadApproval(manifest, key, origin, ca string, force bool) (myce.EnrollmentReleaseApproval, string, error) {
	data, err := os.ReadFile(manifest)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	pub, err := myce.ReadReleasePublicKey(key)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	m, err := myce.VerifyRelease(data, pub)
	if err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	approval := myce.EnrollmentReleaseApproval{SignedRelease: data, PublicKey: pub, Origin: origin, AllowDowngrade: force}
	if ca != "" {
		cert, err := os.ReadFile(ca)
		if err != nil {
			return myce.EnrollmentReleaseApproval{}, "", err
		}
		approval.CACert = string(cert)
	}
	if err = (myce.EnrollmentRelease{Manifest: m, Origin: approval.Origin, CACert: approval.CACert}).Validate(); err != nil {
		return myce.EnrollmentReleaseApproval{}, "", err
	}
	return approval, m.Version, nil
}
