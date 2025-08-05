package cron

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

type Parser struct{}

func NewParser() *Parser {
	return &Parser{}
}

func (p *Parser) Parse(cronExpr string) (*Schedule, error) {
	fields := strings.Fields(cronExpr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("invalid cron expression: expected 5 fields, got %d", len(fields))
	}

	schedule := &Schedule{
		Minute:  fields[0],
		Hour:    fields[1],
		Day:     fields[2],
		Month:   fields[3],
		Weekday: fields[4],
	}

	if err := p.validate(schedule); err != nil {
		return nil, err
	}

	return schedule, nil
}

func (p *Parser) validate(s *Schedule) error {
	if err := p.validateField(s.Minute, 0, 59, "minute"); err != nil {
		return err
	}
	if err := p.validateField(s.Hour, 0, 23, "hour"); err != nil {
		return err
	}
	if err := p.validateField(s.Day, 1, 31, "day"); err != nil {
		return err
	}
	if err := p.validateField(s.Month, 1, 12, "month"); err != nil {
		return err
	}
	if err := p.validateField(s.Weekday, 0, 6, "weekday"); err != nil {
		return err
	}
	return nil
}

func (p *Parser) validateField(field string, min, max int, name string) error {
	if field == "*" {
		return nil
	}

	if strings.Contains(field, "/") {
		parts := strings.Split(field, "/")
		if len(parts) != 2 {
			return fmt.Errorf("invalid step value in %s field", name)
		}
		step, err := strconv.Atoi(parts[1])
		if err != nil || step <= 0 {
			return fmt.Errorf("invalid step value in %s field", name)
		}
		if parts[0] != "*" {
			val, err := strconv.Atoi(parts[0])
			if err != nil || val < min || val > max {
				return fmt.Errorf("invalid %s value: %s", name, parts[0])
			}
		}
		return nil
	}

	if strings.Contains(field, ",") {
		values := strings.Split(field, ",")
		for _, v := range values {
			val, err := strconv.Atoi(v)
			if err != nil || val < min || val > max {
				return fmt.Errorf("invalid %s value: %s", name, v)
			}
		}
		return nil
	}

	val, err := strconv.Atoi(field)
	if err != nil || val < min || val > max {
		return fmt.Errorf("invalid %s value: %s", name, field)
	}

	return nil
}

func (p *Parser) NextExecution(cronExpr string, from time.Time) (time.Time, error) {
	schedule, err := p.Parse(cronExpr)
	if err != nil {
		return time.Time{}, err
	}

	return p.calculateNext(schedule, from), nil
}

func (p *Parser) calculateNext(schedule *Schedule, from time.Time) time.Time {
	t := from.Add(time.Minute).Truncate(time.Minute)

	for i := 0; i < 366*24*60; i++ {
		if p.matchesSchedule(schedule, t) {
			return t
		}
		t = t.Add(time.Minute)
	}

	return time.Time{}
}

func (p *Parser) matchesSchedule(schedule *Schedule, t time.Time) bool {
	return p.matchesField(schedule.Minute, t.Minute()) &&
		p.matchesField(schedule.Hour, t.Hour()) &&
		p.matchesField(schedule.Day, t.Day()) &&
		p.matchesField(schedule.Month, int(t.Month())) &&
		p.matchesField(schedule.Weekday, int(t.Weekday()))
}

func (p *Parser) matchesField(field string, value int) bool {
	if field == "*" {
		return true
	}

	if strings.Contains(field, "/") {
		parts := strings.Split(field, "/")
		step, _ := strconv.Atoi(parts[1])
		if parts[0] == "*" {
			return value%step == 0
		}
		start, _ := strconv.Atoi(parts[0])
		return value >= start && (value-start)%step == 0
	}

	if strings.Contains(field, ",") {
		values := strings.Split(field, ",")
		for _, v := range values {
			val, _ := strconv.Atoi(v)
			if val == value {
				return true
			}
		}
		return false
	}

	val, _ := strconv.Atoi(field)
	return val == value
}

type Schedule struct {
	Minute  string
	Hour    string
	Day     string
	Month   string
	Weekday string
}