// Copyright © Erickson Lopez. MIT License.
using System.Threading.Tasks;

namespace Sample.OrderService;

public interface ILevel
{
    int LevelNumber { get; }

    string Title { get; }

    Task RunAsync();
}
