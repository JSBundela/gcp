# setup.py
import setuptools

setuptools.setup(
    name='fraud-detection-pipeline',
    version='1.0.0',
    install_requires=[
        'apache-beam[gcp]==2.69.0',
        'google-cloud-aiplatform',
        'pandas'
    ],
    packages=setuptools.find_packages(),
)