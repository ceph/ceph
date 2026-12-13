====================
 Service Operations
====================

To retrieve data about our Swift-compatible service, you may execute ``GET`` 
requests using the ``X-Storage-Url`` value retrieved during authentication. 

List Containers
===============

A ``GET`` request that specifies the API version and the account will return
a list of containers for a particular user account. Since the request returns
a particular user's containers, the request requires an authentication token.
The request cannot be made anonymously.

Syntax
~~~~~~

::

	GET /{api version}/{account} HTTP/1.1
	Host: {fqdn}
	X-Auth-Token: {auth-token}



Request Parameters
~~~~~~~~~~~~~~~~~~

``limit``

:Description: Limits the number of results to the specified value.
:Type: Integer
:Required: No

``format``

:Description: Defines the format of the result. 
:Type: String
:Valid Values: ``json`` | ``xml``
:Required: No


``marker``

:Description: Returns a list of results greater than the marker value.
:Type: String
:Required: No



Response Entities
~~~~~~~~~~~~~~~~~

The response contains a list of containers, or returns with an HTTP
204 response code

Account usage headers describe the entire account. ``X-Account-Container-Count``,
``X-Account-Object-Count``, ``X-Account-Bytes-Used``, and the per-storage-policy
headers are independent of ``limit``, ``marker``, ``end_marker``, ``prefix``, and
``reverse``. An empty plain-text listing returns HTTP 204; empty JSON and XML
listings return HTTP 200 with an empty list.

RGW collects account totals before sending headers and retains at most 10,000
selected container rows for the response. A small response limit therefore does
not bound the work needed to calculate account totals. The
``rgw_swift_enforce_content_length`` option controls whether the response includes
``Content-Length``; totals cover the whole account with either setting.

When ``stats=false`` is allowed by ``rgw_swift_need_stats``, listing uses cached
directory counters and omits per-container statistics from the body. This does
not change the scope of the account headers.

``account``

:Description: A list for account information.
:Type: Container

``container``

:Description: The list of containers.
:Type: Container

``name``

:Description: The name of a container.
:Type: String

``bytes``

:Description: The size of the container.
:Type: Integer
