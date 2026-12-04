namespace Library.Cdc;

/// <summary>Day 2 / 05 ex1: mirror of the new table members (topic library.public.members).</summary>
public static class Members
{
    public const string MembersTopic = "library.public.members";

    public static void MembersMirror(string bootstrap, CancellationToken ct) =>
        Examples.Mirror(bootstrap, "members-mirror", MembersTopic, "member_id",
            row => $"{row.Text("member_id"),-8} {row.Text("name"),-22} {row.Text("email"),-20} max_loans={row.Text("max_loans")}",
            ct, printOldRow: true);
}
