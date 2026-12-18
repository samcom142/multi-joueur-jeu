# Multi-Joueur Jeu

Site de jeux de soirée à plusieurs : chacun joue depuis son téléphone dans un salon (code à 4 lettres).
Aucun compte, aucune inscription : un lien, le mot de passe, un pseudo, et c'est parti.

## Jeux (14)
- **Qui est le plus…** : une question, on vote pour un joueur du salon.
- **L'imposteur** : chacun a un mot secret, sauf l'imposteur ; discussion chronométrée puis vote.
- **Le mot sur le front** : un joueur devine le mot affiché sur son téléphone (posé sur son front), un autre valide « Trouvé » / « Passer ».
- **La bombe** : on se passe la bombe en trouvant un mot (syllabe ou catégorie) avant l'explosion.
- **Culture G** : même question pour tous, 4 propositions, points selon la rapidité.
- **Les drapeaux** : trouver le pays du drapeau.
- **Le juste prix** : un produit, une enseigne ; le prix le plus proche gagne.
- **La question piège**, **Esprit commun**, **Réflexes**, **Tu préfères…**, **Je n'ai jamais**, **Le juste chiffre**, **Action ou vérité**.

Thèmes Amour, Humour et Coquin (+18) dans plusieurs jeux. « Mélange » n'inclut jamais le thème +18.

## Espace admin
Bouton **Admin** en haut (code admin : `0506`). On y voit les appareils qui ont ouvert le site et on peut les bloquer ou les débloquer. On peut aussi modifier le nom du site, le mot de passe du site,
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
