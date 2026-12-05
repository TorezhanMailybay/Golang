package task

import (
	"context"
	"fmt"
	"strconv"
)

const MaxInput = 1_000_000_000

type Processor interface {
	Validate(input int) error
	// Process must stop early and return ctx.Err() when ctx is canceled
	// or its deadline expires.
	Process(ctx context.Context, input int) (Result, error)
}

type NumberProcessor struct{}

func (NumberProcessor) Validate(input int) error {
	if input < 2 || input > MaxInput {
		return fmt.Errorf("%w: number must be in range [2, %d], got %d", ErrInvalidInput, MaxInput, input)
	}
	return nil
}

func (p NumberProcessor) Process(ctx context.Context, input int) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if err := p.Validate(input); err != nil {
		return Result{}, err
	}
	factors, err := primeFactors(ctx, input)
	if err != nil {
		return Result{}, err
	}
	return Result{
		IsPrime:  len(factors) == 1,
		Factors:  factors,
		DigitSum: digitSum(input),
		Binary:   strconv.FormatInt(int64(input), 2),
	}, nil
}

// cancelCheckEvery says how often (in loop steps) primeFactors looks at ctx.
const cancelCheckEvery = 1 << 12

func primeFactors(ctx context.Context, n int) ([]int, error) {
	var factors []int
	for d := 2; d*d <= n; d++ {
		if d%cancelCheckEvery == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		for n%d == 0 {
			factors = append(factors, d)
			n /= d
		}
	}
	if n > 1 {
		factors = append(factors, n)
	}
	return factors, nil
}

func digitSum(n int) int {
	sum := 0
	for ; n > 0; n /= 10 {
		sum += n % 10
	}
	return sum
}
