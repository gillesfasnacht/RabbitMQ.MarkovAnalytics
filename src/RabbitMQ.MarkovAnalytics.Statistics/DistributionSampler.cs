using RabbitMQ.MarkovAnalytics.Contracts.Statistics;

namespace RabbitMQ.MarkovAnalytics.Statistics;

public sealed class DistributionSampler
{
    private readonly Random _random;

    public DistributionSampler(int seed)
    {
        _random = new Random(seed);
    }

    public double Sample(DistributionType distribution, double mean)
    {
        if (!double.IsFinite(mean) || mean <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(mean));
        }

        return distribution switch
        {
            DistributionType.Constant => mean,

            DistributionType.Exponential => SampleExponential(mean),

            _ => throw new ArgumentOutOfRangeException(nameof(distribution))
        };
    }

    private double SampleExponential(double mean)
    {
        double u = _random.NextDouble();

        return -mean * Math.Log(1.0 - u);
    }
}
