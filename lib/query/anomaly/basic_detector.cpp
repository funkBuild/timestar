#include "basic_detector.hpp"

#include <algorithm>
#include <cmath>
#include <numeric>

namespace timestar {
namespace anomaly {

AnomalyOutput BasicDetector::detect(const AnomalyInputView& input, const AnomalyConfig& config) {
    // Use optimized path for all cases
    return detectOptimized(input, config);
}

AnomalyOutput BasicDetector::detectOptimized(const AnomalyInputView& input, const AnomalyConfig& config) {
    AnomalyOutput output;

    if (input.empty()) {
        return output;
    }

    size_t n = input.size();
    output.upper.resize(n);
    output.lower.resize(n);
    output.scores.resize(n);
    output.predictions.resize(n);

    size_t windowSize = std::max<size_t>(config.windowSize, 1);
    double bounds = config.bounds;
    size_t minDataPoints = config.minDataPoints;

    // Use incremental rolling stats for O(N) complexity
    simd::IncrementalRollingStats stats(windowSize);

    double* __restrict__ upper = output.upper.data();
    double* __restrict__ lower = output.lower.data();
    double* __restrict__ scores = output.scores.data();
    double* __restrict__ predictions = output.predictions.data();
    const double* __restrict__ vals = input.values.data();

    const double qnan = std::numeric_limits<double>::quiet_NaN();
    const double posInf = std::numeric_limits<double>::infinity();
    const double negInf = -posInf;

    size_t finiteCount = 0;
    size_t anomalyCount = 0;

    // Single fused pass over input: avoids allocating 8MB scale + ready arrays
    // and cuts 5 DRAM passes down to 1 while staying bit-identical.
    for (size_t i = 0; i < n; ++i) {
        const double value = vals[i];

        if (!std::isfinite(value)) [[unlikely]] {
            upper[i] = qnan;
            lower[i] = qnan;
            scores[i] = 0.0;
            predictions[i] = stats.count() > 0 ? stats.mean() : 0.0;
            continue;
        }

        if (finiteCount < minDataPoints) [[unlikely]] {
            upper[i] = posInf;
            lower[i] = negInf;
            scores[i] = 0.0;
            predictions[i] = value;
            stats.update(value);
            ++finiteCount;
            continue;
        }

        // Get current statistics before updating with this point
        const double currentMean = stats.mean();
        const double currentStddev = stats.stddev();
        predictions[i] = currentMean;

        double effectiveStddev = std::max(currentStddev, std::abs(currentMean) * 0.01);
        if (effectiveStddev < 1e-10) {
            effectiveStddev = 1.0;  // Fallback for zero/constant series
        }

        const double margin = bounds * effectiveStddev;
        const double u = currentMean + margin;
        const double l = currentMean - margin;
        upper[i] = u;
        lower[i] = l;

        double score = 0.0;
        if (value > u) {
            score = value - u;
            ++anomalyCount;
        } else if (value < l) {
            score = l - value;
            ++anomalyCount;
        }
        scores[i] = score;

        stats.update(value);
    }

    output.anomalyCount = anomalyCount;
    return output;
}

}  // namespace anomaly
}  // namespace timestar
