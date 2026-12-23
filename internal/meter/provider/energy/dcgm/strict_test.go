package dcgm

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestStrictEnergyRejectsInvalidEvidence(t *testing.T) {
	tests := []struct {
		name   string
		body   string
		status int
		valid  bool
	}{
		{"valid counter", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 12500\n", 200, true},
		{"HTTP failure", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 12500\n", 503, false},
		{"unknown units", "DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 12500\n", 200, false},
		{"megajoules are not millijoules", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (MJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 1\n", 200, false},
		{"missing UUID", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{gpu=\"0\"} 12500\n", 200, false},
		{"duplicate device", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\",gpu=\"0\"} 10\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\",gpu=\"1\"} 20\n", 200, false},
		{"negative", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} -1\n", 200, false},
		{"nonfinite", "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\nDCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} NaN\n", 200, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tt.status)
				fmt.Fprint(w, tt.body)
			}))
			defer server.Close()
			value, err := New(map[string]string{"endpoint": server.URL}).StrictDeviceEnergyJoules(context.Background())
			if (err == nil) != tt.valid {
				t.Fatalf("valid=%v result=%v err=%v", tt.valid, value, err)
			}
			if tt.valid && value["GPU-a"] != 12.5 {
				t.Fatalf("expected millijoules converted to joules: %v", value)
			}
		})
	}
}

func TestStrictDeviceEnergyAndTemp(t *testing.T) {
	body := "# HELP DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION Energy (mJ)\n" +
		"DCGM_FI_DEV_TOTAL_ENERGY_CONSUMPTION{UUID=\"GPU-a\"} 12500\n" +
		"# HELP DCGM_FI_DEV_GPU_TEMP GPU temperature (in C).\n" +
		"DCGM_FI_DEV_GPU_TEMP{UUID=\"GPU-a\"} 42\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, body)
	}))
	defer server.Close()

	provider := newProvider(server.URL)
	energy, temps, err := provider.StrictDeviceEnergyAndTemp(context.Background())
	if err != nil {
		t.Fatalf("StrictDeviceEnergyAndTemp failed: %v", err)
	}
	if energy["GPU-a"] != 12.5 {
		t.Fatalf("energy = %v, want 12.5", energy["GPU-a"])
	}
	if temps["GPU-a"] != 42 {
		t.Fatalf("temp = %v, want 42", temps["GPU-a"])
	}
}
