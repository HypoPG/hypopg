.. _hypothetical_indexes:

Hypothetical Indexes
====================

A hypothetical, or virtual, index is an index that does not really exist, and
therefore does not cost CPU, disk or any resource to create. They are useful to
find out whether specific indexes can increase the performance for problematic
queries, since you can discover if PostgreSQL will use these indexes or not
without having to spend resources to create them.

Creating a hypothetical index or estimating its size requires table-level
``SELECT`` permission.  Column-level grants alone are insufficient. Both
actions are rejected when row-level security applies to the current user,
because the estimates use statistics for the entire table. Table owners who are
not subject to row-level security, superusers, and roles with ``BYPASSRLS`` can
still use hypothetical indexes if they have the required read permission.

Permissions are checked again whenever a hypothetical index is used, as
changing roles or revoking access can prevent the use of a hypothetical index
that was created and used earlier in the same session.
