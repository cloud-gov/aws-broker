package elasticsearch

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
)

func TestValidateVolumeType(t *testing.T) {
	testCases := map[string]struct {
		storageType string
		expectedErr bool
	}{
		"invalid": {
			storageType: "io1",
			expectedErr: true,
		},
		"empty": {
			storageType: "",
			expectedErr: false,
		},
		"gp2": {
			storageType: "gp2",
			expectedErr: true,
		},
		"gp3": {
			storageType: "gp3",
			expectedErr: false,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateVolumeType(aws.String(test.storageType))
			if test.expectedErr && err == nil {
				t.Fatalf("expected error")
			}
			if !test.expectedErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
		})
	}
}

func TestValidateVolumeSize(t *testing.T) {
	testCases := map[string]struct {
		volumeSize  *int
		expectedErr bool
	}{
		"nil is a no-op": {
			volumeSize:  nil,
			expectedErr: false,
		},
		"zero is rejected": {
			volumeSize:  aws.Int(0),
			expectedErr: true,
		},
		"negative is rejected": {
			volumeSize:  aws.Int(-5),
			expectedErr: true,
		},
		"within max is accepted": {
			volumeSize:  aws.Int(50),
			expectedErr: false,
		},
		"at max is accepted": {
			volumeSize:  aws.Int(MaxVolumeSize),
			expectedErr: false,
		},
		"over max is rejected": {
			volumeSize:  aws.Int(MaxVolumeSize + 1),
			expectedErr: true,
		},
	}

	for name, test := range testCases {
		t.Run(name, func(t *testing.T) {
			err := validateVolumeSize(test.volumeSize)
			if test.expectedErr && err == nil {
				t.Fatalf("expected error")
			}
			if !test.expectedErr && err != nil {
				t.Fatalf("unexpected error: %s", err)
			}
		})
	}
}
