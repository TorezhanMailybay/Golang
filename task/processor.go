package task

import (
	"fmt"
	"strconv"
)

const MaxInput = 1_000_000_000

type Processor interface {
	Validate(input int) error
	Process(input int) (Result, error)
}

type NumberProcessor struct{}

func (NumberProcessor) Validate(input int) error {
	if input < 2 || input > MaxInput {
		return fmt.Errorf("%w: number must be in range [2, %d], got %d", ErrInvalidInput, MaxInput, input)
	}
	return nil
}

func (p NumberProcessor) Process(input int) (Result, error) {
	if err := p.Validate(input); err != nil {
		return Result{}, err
	}
	factors := primeFactors(input)
	return Result{
		IsPrime:  len(factors) == 1,
		Factors:  factors,
		DigitSum: digitSum(input),
		Binary:   strconv.FormatInt(int64(input), 2),
	}, nil
}

func primeFactors(n int) []int {
	var factors []int
	for d := 2; d*d <= n; d++ {
		for n%d == 0 {
			factors = append(factors, d)
			n /= d
		}
	}
	if n > 1 {
		factors = append(factors, n)
	}
	return factors
}

func digitSum(n int) int {
	sum := 0
	for ; n > 0; n /= 10 {
		sum += n % 10
	}
	return sum
}
