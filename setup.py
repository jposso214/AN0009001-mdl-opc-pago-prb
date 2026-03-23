""" Setup file """
from setuptools import setup
from setuptools import find_packages
from glob import glob
from os.path import splitext
from os.path import basename
import versioneer

setup(
    name = 'an0009001-mdl-opc-pago-prb',
    description = 'modelo de pronstico mensual que termina si el cliente en mora aceptar o no una opciones pago preaprobadas para gestin directa o con aliados',
    url = 'https://GrupoBancolombia@dev.azure.com/GrupoBancolombia/Vicepresidencia%20de%20Innovaci%C3%B3n%20y%20Transformaci%C3%B3n%20Digital/_git/an0009001-mdl-opc-pago-prb',
    author = 'jposso',
    author_email = 'jposso@bancolombia.com.co',
    license = '...',
    packages = find_packages('src'),
    package_dir={'': 'src'},
    py_modules=[splitext(basename(path))[0] for path in glob('src/*.py')],
    python_requires='>=3.9.12',
    entry_points = {
        'console_scripts': ['an0009001_mdl_opc_pago_prb = an0009001_mdl_opc_pago_prb.ejecucion:main']
    },
    install_requires = [
    'future_fstrings',
    'orquestador2>=1.3.2',
    'scikit-learn',
    'joblib',
    'pymsteams',
    'holidays',
    'sparky-bc',
    'openpyxl',
    'pycaret',
    'reportlab',
    'seaborn'
    ],
    include_package_data = True,
    version=versioneer.get_version(),
    cmdclass=versioneer.get_cmdclass(),
)
