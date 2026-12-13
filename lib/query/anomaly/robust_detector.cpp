#include "robust_detector.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <limits>
#include <vector>

namespace timestar::anomaly {
namespace {

double medianInPlace(std::vector<double>& values) {
    const size_t n = values.size();
    const size_t middle = n / 2;
    std::nth_element(values.begin(), values.begin() + middle, values.end());
    if (n & 1)
        return values[middle];
    return (values[middle] + *std::max_element(values.begin(), values.begin() + middle)) / 2.0;
}

// Fixed-capacity sliding window that keeps a sorted copy of its finite values.
// Provides O(1) median and O(log W) MAD with zero per-point heap allocations.
class SortedSlidingWindow {
public:
    explicit SortedSlidingWindow(size_t capacity) : cap_(capacity) {
        ring_.reserve(capacity);
        sorted_.reserve(capacity);
    }

    bool empty() const { return sorted_.empty(); }
    size_t size() const { return sorted_.size(); }

    double median() const {
        const size_t m = sorted_.size();
        const size_t half = m / 2;
        if (m & 1)
            return sorted_[half];
        return (sorted_[half] + sorted_[half - 1]) / 2.0;
    }

    // Exact median of |sorted_[k] - center| where center == median().
    // Because sorted_ is ascending and sorted_[0..half-1] <= center <= sorted_[half..m-1],
    // L[i] = center - sorted_[half-1-i] and R[j] = sorted_[half+j] - center are both
    // sorted ascending. The median of two sorted arrays is found in O(log W).
    double mad(double center) const {
        const size_t m = sorted_.size();
        const size_t lenL = m / 2;
        const size_t lenR = m - lenL;
        const double* const s = sorted_.data();

        auto getL = [s, lenL, center](size_t i) -> double { return center - s[lenL - 1 - i]; };
        auto getR = [s, lenL, center](size_t j) -> double { return s[lenL + j] - center; };

        const size_t leftCount = (m + 1) / 2;
        size_t lo = leftCount > lenR ? leftCount - lenR : 0;
        size_t hi = std::min(lenL, leftCount);

        while (lo < hi) {
            const size_t i = lo + (hi - lo) / 2;
            const size_t j = leftCount - i;
            if (i < lenL && j > 0 && getR(j - 1) > getL(i)) {
                lo = i + 1;
            } else {
                hi = i;
            }
        }

        const size_t i = lo;
        const size_t j = leftCount - i;
        const double maxLeft = (i == 0) ? getR(j - 1) : (j == 0 ? getL(i - 1) : std::max(getL(i - 1), getR(j - 1)));
        if (m & 1) {
            return maxLeft;
        }
        const double minRight = (i == lenL) ? getR(j) : (j == lenR ? getL(i) : std::min(getL(i), getR(j)));
        return (minRight + maxLeft) / 2.0;
    }

    void push(double value) {
        if (cap_ == 0)
            return;
        if (ring_.size() < cap_) {
            ring_.push_back(value);
            auto pos = std::lower_bound(sorted_.begin(), sorted_.end(), value);
            sorted_.insert(pos, value);
            return;
        }
        const double evicted = ring_[head_];
        ring_[head_] = value;
        if (++head_ == cap_)
            head_ = 0;

        if (evicted == value)
            return;

        double* const data = sorted_.data();
        const size_t n = sorted_.size();
        const size_t oldIdx = static_cast<size_t>(std::lower_bound(data, data + n, evicted) - data);
        if (value > evicted) {
            const size_t insIdx = static_cast<size_t>(std::lower_bound(data + oldIdx + 1, data + n, value) - data);
            const size_t targetIdx = insIdx - 1;
            if (targetIdx > oldIdx) {
                std::memmove(data + oldIdx, data + oldIdx + 1, (targetIdx - oldIdx) * sizeof(double));
            }
            data[targetIdx] = value;
        } else {
            const size_t insIdx = static_cast<size_t>(std::lower_bound(data, data + oldIdx, value) - data);
            if (oldIdx > insIdx) {
                std::memmove(data + insIdx + 1, data + insIdx, (oldIdx - insIdx) * sizeof(double));
            }
            data[insIdx] = value;
        }
    }

private:
    size_t cap_;
    size_t head_ = 0;
    std::vector<double> ring_;
    std::vector<double> sorted_;
};

}  // namespace

AnomalyOutput RobustDetector::detect(const AnomalyInputView& input, const AnomalyConfig& config) {
    AnomalyOutput output;
    const size_t n = input.size();
    if (n == 0)
        return output;
    const double missing = std::numeric_limits<double>::quiet_NaN();
    output.predictions.resize(n, missing);
    output.upper.resize(n, std::numeric_limits<double>::infinity());
    output.lower.resize(n, -std::numeric_limits<double>::infinity());
    output.scores.resize(n, 0.0);

    // Fixed-size, trailing windows make a classification independent of values
    // appended later. Centred STL both anticipated spikes and repainted alerts;
    // its whole-range MAD even let future spikes widen every earlier bound.
    const size_t window = std::max(config.windowSize, config.minDataPoints);
    const size_t period = seasonalityToPeriod(config.seasonality, estimateInterval(input.timestamps));
    const size_t cycles = std::max<size_t>(3, config.stlSeasonalWindow);

    double* __restrict__ predOut = output.predictions.data();
    double* __restrict__ upperOut = output.upper.data();
    double* __restrict__ lowerOut = output.lower.data();
    double* __restrict__ scoreOut = output.scores.data();
    const double* __restrict__ vals = input.values.data();

    size_t finiteCount = 0;
    size_t anomalyCount = 0;

    if (period == 0) {
        // Non-seasonal fast path: history supplies both prediction (median) and MAD.
        SortedSlidingWindow history(window);
        for (size_t i = 0; i < n; ++i) {
            const double value = vals[i];
            if (!std::isfinite(value)) [[unlikely]] {
                upperOut[i] = lowerOut[i] = missing;
                continue;
            }
            const bool hasHistory = !history.empty();
            const double prediction = hasHistory ? history.median() : value;
            predOut[i] = prediction;
            if (finiteCount >= config.minDataPoints && history.size() >= config.minDataPoints) [[likely]] {
                double sigma = 1.4826 * history.mad(prediction);
                sigma = std::max(sigma, std::abs(prediction) * 0.01);
                if (sigma < 1e-10)
                    sigma = 1.0;
                const double margin = config.bounds * sigma;
                const double u = prediction + margin;
                const double l = prediction - margin;
                upperOut[i] = u;
                lowerOut[i] = l;
                const double s = std::max({value - u, l - value, 0.0});
                scoreOut[i] = s;
                if (s > 0.0)
                    ++anomalyCount;
            }
            history.push(value);
            ++finiteCount;
        }
    } else {
        // Seasonal path: compare the same phase in previous cycles, and maintain
        // a sorted sliding window of one-step prediction residuals for O(log W) MAD.
        SortedSlidingWindow residuals(window);
        std::vector<double> baseline;
        baseline.reserve(cycles);
        for (size_t i = 0; i < n; ++i) {
            const double value = vals[i];
            if (!std::isfinite(value)) [[unlikely]] {
                upperOut[i] = lowerOut[i] = missing;
                continue;
            }
            baseline.clear();
            const size_t maxCycle = std::min(cycles, i / period);
            for (size_t cycle = 1; cycle <= maxCycle; ++cycle) {
                const double previous = vals[i - cycle * period];
                if (std::isfinite(previous))
                    baseline.push_back(previous);
            }
            const double prediction = baseline.empty() ? value : medianInPlace(baseline);
            predOut[i] = prediction;
            if (finiteCount >= config.minDataPoints && baseline.size() >= 2) [[likely]] {
                double sigma = 0.0;
                if (!residuals.empty()) {
                    const double center = residuals.median();
                    sigma = 1.4826 * residuals.mad(center);
                }
                sigma = std::max(sigma, std::abs(prediction) * 0.01);
                if (sigma < 1e-10)
                    sigma = 1.0;
                const double margin = config.bounds * sigma;
                const double u = prediction + margin;
                const double l = prediction - margin;
                upperOut[i] = u;
                lowerOut[i] = l;
                const double s = std::max({value - u, l - value, 0.0});
                scoreOut[i] = s;
                if (s > 0.0)
                    ++anomalyCount;
            }
            if (!baseline.empty()) {
                residuals.push(value - prediction);
            }
            ++finiteCount;
        }
    }

    output.anomalyCount = anomalyCount;
    return output;
}
}  // namespace timestar::anomaly
