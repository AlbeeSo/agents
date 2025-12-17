package utils

import (
	"testing"
	"time"
)

func TestParseDuration(t *testing.T) {
	tests := []struct {
		name    string
		input   string
		want    time.Duration
		wantErr bool
	}{
		{
			name:    "valid duration - seconds",
			input:   "5s",
			want:    5 * time.Second,
			wantErr: false,
		},
		{
			name:    "valid duration - minutes",
			input:   "10m",
			want:    10 * time.Minute,
			wantErr: false,
		},
		{
			name:    "valid duration - hours",
			input:   "2h",
			want:    2 * time.Hour,
			wantErr: false,
		},
		{
			name:    "valid duration - days",
			input:   "2d",
			want:    2 * 24 * time.Hour,
			wantErr: false,
		},
		{
			name:    "invalid duration - milliseconds",
			input:   "500ms",
			want:    500 * time.Millisecond,
			wantErr: false,
		},
		{
			name:    "invalid duration - empty string",
			input:   "",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "invalid duration - invalid unit",
			input:   "5x",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "invalid duration - missing unit",
			input:   "10",
			want:    time.Duration(0),
			wantErr: true,
		},
		{
			name:    "valid duration - negative value",
			input:   "-5s",
			want:    -5 * time.Second,
			wantErr: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseDuration(tt.input)
			if (err != nil) != tt.wantErr {
				t.Errorf("ParseDuration() error = %v, wantErr %v", err, tt.wantErr)
				return
			}
			if got != tt.want {
				t.Errorf("ParseDuration() = %v, want %v", got, tt.want)
			}
		})
	}
}
