package monitoring

import instana "github.com/instana/go-sensor"

var Sensor *instana.Sensor

func NewInstanaSensor(serviceName string) *instana.Sensor {
	Sensor = instana.NewSensor(serviceName)
	return Sensor
}
