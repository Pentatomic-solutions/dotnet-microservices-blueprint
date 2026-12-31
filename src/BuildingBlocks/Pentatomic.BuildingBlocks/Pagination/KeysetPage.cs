namespace Pentatomic.BuildingBlocks.Pagination;

public sealed record KeysetPage<T>(
    IReadOnlyList<T> Items,
    string? NextCursor,
    bool HasMore);
