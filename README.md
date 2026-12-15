# Multi-Joueur Jeu

Site de jeux de soirée à plusieurs : chacun joue depuis son téléphone dans un salon (code à 4 lettres).
Aucun compte, aucune inscription : un lien, le mot de passe, un pseudo, et c'est parti.

## Jeux
- **Qui est le plus…** : une question, on vote pour un joueur du salon (thèmes : Délire, Soirée, Amour, Avenir, Sans filtre).
- **Tu préfères…** : deux choix impossibles.
- **Quiz express** : 20 secondes, 4 réponses (Culture G, Géographie, Ciné & séries, Sport, Sciences).
- **L'imposteur** : un joueur a un mot différent, à démasquer.
- **Je n'ai jamais** : « Moi si ! » ou « Jamais », révélé à la fin.
- **Le juste chiffre** : le plus proche de la bonne réponse gagne.
- **Action ou vérité**.
- **La question piège** : tout le monde répond à la même question sauf l'imposteur ; on lit les réponses, on débat, on vote.
- **Esprit commun** : un thème, chacun écrit un mot ; 1 point par joueur qui a écrit pareil.
- **Réflexes** : touche l'écran dès qu'il passe au vert.

L'imposteur : chacun voit son mot sur son téléphone, un minuteur de discussion (30 s à 3 min) tourne, puis chacun vote sur son écran.

## Espace admin
Bouton **Admin** en haut (code admin par défaut : `9999`, à changer). On peut y modifier le nom du site, le mot de passe du site,
le message de l'écran d'accès, le message d'accueil, le nombre maximum de joueurs par salon (5 par défaut),
le temps de discussion par défaut et les jeux disponibles.

## Modifier le code
Les sources sont dans `src/` (questions dans `src/data.js`). `python3 build.py` regénère `index.html`, un fichier unique
qui contient tout.

## Fonctionnement
Site 100 % statique (GitHub Pages suffit). Les téléphones d'un même salon se synchronisent via un relais
public MQTT (HiveMQ, avec EMQX et Mosquitto en secours). L'hôte fait foi ; s'il quitte ou perd la connexion,
un autre joueur reprend automatiquement la main.
Le mot de passe est une simple barrière côté navigateur, pas une vraie sécurité.
