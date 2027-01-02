#!/usr/bin/python
from setuptools import setup, find_packages

setup(
    name='s3tests',
    version='0.0.1',
    packages=find_packages(),
    package_data={
        's3tests.smithy': ['aws_models_snapshot.json'],
    },

    author='Tommi Virtanen',
    author_email='tommi.virtanen@dreamhost.com',
    description='Unofficial Amazon AWS S3 compatibility tests',
    license='MIT',
    keywords='s3 web testing',

    install_requires=[
        'boto3 >=1.0.0',
        'PyYAML',
        'munch >=2.0.0',
        'gevent >=1.0',
        'isodate >=0.4.4',
        ],
    )
