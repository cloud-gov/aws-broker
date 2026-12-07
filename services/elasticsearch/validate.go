package elasticsearch

import "fmt"

// MaxVolumeSize is the largest EBS volume size, in GiB, that a customer may
// request for a brokered Elasticsearch/OpenSearch instance via the
// "volume_size" update parameter.
const MaxVolumeSize = 100

func validateVolumeType(volumeType *string) error {
	if volumeType == nil {
		return nil
	}
	switch *volumeType {
	case "", "gp3":
		return nil
	default:
		return fmt.Errorf("volume type is not supported: %s", *volumeType)
	}
}

func validateVolumeSize(volumeSize *int) error {
	if volumeSize == nil {
		return nil
	}
	if *volumeSize <= 0 {
		return fmt.Errorf("volume size must be a positive number of GiB: %d", *volumeSize)
	}
	if *volumeSize > MaxVolumeSize {
		return fmt.Errorf("invalid volume size %d; must be <= %d GiB", *volumeSize, MaxVolumeSize)
	}
	return nil
}
