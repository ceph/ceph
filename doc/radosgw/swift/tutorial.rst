==========
 Tutorial
==========

.. meta::
   :description: Choose Java, Python or Ruby example code for the Ceph Object Gateway (RGW) Swift API, which connects to RGW, creates and lists containers and objects, adds and reads object metadata, and deletes them.
   :ceph-page-type: assembly

The Swift-compatible API tutorials follow a simple container-based object 
lifecycle. The first step requires you to set up a connection between your
client and the RADOS Gateway server. Then, you may follow a natural 
container and object lifecycle, including adding and retrieving object 
metadata. See example code for the following languages:

- :ref:`Java <java_swift>`
- :ref:`Python <python_swift>`
- :ref:`Ruby <ruby_swift>`


.. ditaa::

           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           |    Create a Connection     |------->|      Create a Container     |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+
                                                                |
                         +--------------------------------------+ 
                         |
                         v
           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           |     Create an Object       |------->| Add/Update Object Metadata  |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+
                                                                |
                         +--------------------------------------+ 
                         |
                         v
           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           |   List Owned Containers    |------->| List a Container's Contents |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+
                                                                |
                         +--------------------------------------+ 
                         |
                         v
           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           | Get an Object's Metadata   |------->|     Retrieve an Object      |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+
                                                                |
                         +--------------------------------------+ 
                         |
                         v
           +----------------------------+        +-----------------------------+
           |                            |        |                             |
           |      Delete an Object      |------->|      Delete a Container     |
           |                            |        |                             |
           +----------------------------+        +-----------------------------+

