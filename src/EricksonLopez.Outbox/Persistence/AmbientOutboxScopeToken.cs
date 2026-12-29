// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;

namespace EricksonLopez.Outbox.Persistence;

internal sealed class AmbientOutboxScopeToken : IDisposable
{
    private Action? _restore;

    public AmbientOutboxScopeToken(Action restore)
    {
        _restore = restore;
    }

    public void Dispose()
    {
        var action = Interlocked.Exchange(ref _restore, null);
        action?.Invoke();
    }
}
